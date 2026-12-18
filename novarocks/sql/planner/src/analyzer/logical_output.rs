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

//! SQL semantic output provenance for physically ambiguous scalar values.

#[cfg(test)]
use arrow::datatypes::{DataType, Field};
use novarocks_catalog_types::schema::SqlType;
#[cfg(test)]
use novarocks_scalar_types::arrow_logical_type::LogicalType;
#[cfg(test)]
use novarocks_scalar_types::arrow_logical_type::field_with_logical_type;
#[cfg(test)]
use novarocks_sql_parser::Span;
use novarocks_sql_parser::ast;

use super::{AnalyzerContext, scope::AnalyzerScope};
#[cfg(test)]
use crate::analysis::ExprKind;
use crate::analysis::TypedExpr;
use crate::analyze_error::AnalyzeError;

#[cfg(test)]
#[path = "logical_container.rs"]
mod container;

enum OutputProjectionError {
    Source(crate::execution_value_type::ExecutionColumnTypeError),
    Control(novarocks_scalar_types::CompileControlError),
}
impl From<crate::execution_value_type::ExecutionColumnTypeError> for OutputProjectionError {
    fn from(error: crate::execution_value_type::ExecutionColumnTypeError) -> Self {
        Self::Source(error)
    }
}
impl AnalyzerContext<'_> {
    pub(super) fn logical_output_type(
        &self,
        _source: Option<&ast::Expr>,
        expression: &TypedExpr,
        _scope: &AnalyzerScope,
    ) -> Result<Option<SqlType>, AnalyzeError> {
        use novarocks_scalar_types::{CompileCheckpoints, CompilePhase};
        let mut work = CompileCheckpoints::try_new(self.control, CompilePhase::Validate)
            .map_err(AnalyzeError::control)?;
        let result = crate::execution_value_type::sql_type_from_execution_value_observed(
            expression.value_type.typed_binding(),
            |units| {
                for _ in 0..units {
                    work.step().map_err(OutputProjectionError::Control)?;
                }
                // The projector calls before each actual name/container copy.
                work.flush().map_err(OutputProjectionError::Control)
            },
        );
        if let Err(OutputProjectionError::Control(error)) = &result {
            return Err(AnalyzeError::control(error.clone()));
        }
        work.finish().map_err(AnalyzeError::control)?;
        match result {
            Ok(projected) => Ok(Some(projected)),
            // SQL declarations have no NULL/Union/unsigned leaf vocabulary.
            // Absence of presentation never changes the complete bound type.
            Err(OutputProjectionError::Source(
                crate::execution_value_type::ExecutionColumnTypeError::UnrepresentableValue(_)
                | crate::execution_value_type::ExecutionColumnTypeError::UnrepresentableCarrier(_),
            )) => Ok(None),
            Err(OutputProjectionError::Source(error)) => {
                Err(AnalyzeError::internal(error.to_string()))
            }
            Err(OutputProjectionError::Control(_)) => {
                unreachable!("original control already returned")
            }
        }
    }

    pub(super) fn json_list_provenance(
        &self,
        _source: Option<&ast::Expr>,
        expression: &TypedExpr,
        _scope: &AnalyzerScope,
    ) -> bool {
        use novarocks_scalar_types::{ValueKind, ValueLogicalType};
        matches!(expression.value_type.value_type().kind(), ValueKind::List(item) if item.domain() == Some(ValueLogicalType::Json))
    }
}

#[cfg(test)]
mod scalar_domain_tests {
    use super::*;
    use crate::catalog::{PlannerTableProvider, ResolvedAnalyzerTable};
    use crate::column_id::ColumnRefFactory;
    use crate::planner::table::{SqlScanKind, TableDef};
    use novarocks_catalog_types::schema::ColumnDef;
    use std::cell::{Cell, RefCell};
    use std::rc::Rc;
    use std::sync::Arc;

    struct Catalog;
    fn declared(name: &str, data_type: DataType, logical_type: SqlType) -> ColumnDef {
        ColumnDef {
            name: name.into(),
            data_type,
            nullable: true,
            write_default: None,
            logical_type: Some(logical_type),
        }
    }
    impl PlannerTableProvider for Catalog {
        fn resolve_table_for_analysis(
            &self,
            catalog: Option<&str>,
            database: &str,
            table: &str,
        ) -> Result<ResolvedAnalyzerTable, String> {
            let json_item = field_with_logical_type(
                Field::new("item", DataType::LargeBinary, true),
                LogicalType::Json,
            );
            let planner = TableDef {
                name: table.into(),
                columns: vec![
                    declared("j", DataType::LargeBinary, SqlType::Json),
                    declared("h", DataType::Binary, SqlType::Hll),
                    declared("b", DataType::Binary, SqlType::Bitmap),
                    declared("s", DataType::Utf8, SqlType::String),
                    declared("v", DataType::LargeBinary, SqlType::Variant),
                    declared("o", DataType::Binary, SqlType::Object),
                    declared("p", DataType::Binary, SqlType::Percentile),
                    declared(
                        "a",
                        DataType::List(Arc::new(json_item)),
                        SqlType::Array(Box::new(SqlType::Json)),
                    ),
                    declared(
                        "m",
                        DataType::Map(
                            Arc::new(Field::new(
                                "entries",
                                DataType::Struct(
                                    vec![
                                        Field::new("key", DataType::Utf8, false),
                                        Field::new("value", DataType::Binary, true),
                                    ]
                                    .into(),
                                ),
                                false,
                            )),
                            false,
                        ),
                        SqlType::Map(Box::new(SqlType::String), Box::new(SqlType::Hll)),
                    ),
                    declared(
                        "r",
                        DataType::Struct(
                            vec![
                                Field::new("json", DataType::LargeBinary, true),
                                Field::new("bitmap", DataType::Binary, true),
                            ]
                            .into(),
                        ),
                        SqlType::Struct(vec![
                            ("json".into(), SqlType::Json),
                            ("bitmap".into(), SqlType::Bitmap),
                        ]),
                    ),
                ],
                iceberg_row_lineage_metadata_columns: vec![],
                source: crate::compiler::mv_rewrite::test_scan_source_for(
                    "ice",
                    database,
                    table,
                    SqlScanKind::ConnectorRead,
                ),
            };
            Ok(ResolvedAnalyzerTable::from_planner(
                catalog, database, planner,
            ))
        }
    }
    fn query(sql: &str) -> ast::Query {
        let query = &mut novarocks_sql_parser::parser::parse_query(sql).unwrap();
        query.clone()
    }
    fn output_domains(
        authors: &dyn crate::compiler::SqlFunctionCatalog,
        sql: &str,
    ) -> Vec<Option<SqlType>> {
        let (query, _, factory) =
            super::super::analyze(authors, &query(sql), &Catalog, "db").unwrap();
        query
            .output_columns
            .iter()
            .map(|column| factory.logical_type(column.column_id))
            .collect()
    }
    fn fixture_control() -> &'static crate::compiler::SqlCompileControl {
        static CONTROL: std::sync::OnceLock<crate::compiler::SqlCompileControl> =
            std::sync::OnceLock::new();
        CONTROL.get_or_init(crate::compiler::SqlCompileControl::unbounded)
    }
    fn context(factory: Rc<RefCell<ColumnRefFactory>>) -> AnalyzerContext<'static> {
        context_with_control(factory, fixture_control())
    }
    fn context_with_control<'a>(
        factory: Rc<RefCell<ColumnRefFactory>>,
        control: &'a crate::compiler::SqlCompileControl,
    ) -> AnalyzerContext<'a> {
        AnalyzerContext {
            purpose: crate::analyzer::QueryAnalysisPurpose::Ordinary,
            effects: Default::default(),
            grouping_scope: std::cell::RefCell::new(None),
            materialized_values: None,
            statement_relation: None,
            prepared_parameters: None,
            table_sequence: None,
            constant_policy: crate::constant::test_constant_policy(),
            control,
            catalog: &Catalog,
            current_database: "db",
            function_catalog: sql_catalog![Collection, Value, Json, Window],
            sql_semantics: Default::default(),
            factory,
            view_stack: Default::default(),
            ctes: Default::default(),
            pending_ctes: Default::default(),
            next_subquery_id: Cell::new(0),
            collected_subqueries: RefCell::new(Vec::new()),
            cte_registry: RefCell::new(Default::default()),
        }
    }

    #[test]
    fn m07_json_list_explicit_literal_target_keeps_its_source_decision() {
        assert_eq!(
            output_domains(
                sql_catalog![Text, Collection, Json],
                "select CAST([] AS ARRAY<json>),CAST([null] AS ARRAY<json>)"
            ),
            vec![Some(SqlType::Array(Box::new(SqlType::Json))); 2],
        );
        assert_eq!(
            output_domains(
                sql_catalog![Text, Collection, Json],
                "with q as (select CAST([] AS ARRAY<json>) as j) select concat(j, CAST(ARRAY[] AS ARRAY(JSON))) from q"
            ),
            vec![Some(SqlType::Array(Box::new(SqlType::Json)))],
        );
        assert_eq!(
            output_domains(
                sql_catalog![Text, Collection, Json],
                "select CAST([json_object('k':1 RETURNING JSON)] AS ARRAY<varchar>),CAST(['plain'] AS ARRAY<json>)"
            ),
            vec![
                Some(SqlType::Array(Box::new(SqlType::String))),
                Some(SqlType::Array(Box::new(SqlType::Json)))
            ],
        );
        assert_eq!(
            output_domains(
                sql_catalog![Text, Collection, Json],
                "select cast(['plain'] as array<json>)"
            ),
            vec![Some(SqlType::Array(Box::new(SqlType::Json)))],
        );
        for (sql, mode) in [
            (
                "select cast(['plain'] as array<json>)",
                novarocks_scalar_types::TrinoCastMode::Explicit,
            ),
            (
                "select try_cast(['plain'] as array<json>)",
                novarocks_scalar_types::TrinoCastMode::Try,
            ),
        ] {
            let expressions = output_expressions(sql);
            let expression = &expressions[0];
            assert_eq!(
                expression.value_type,
                crate::test_value_types::string_list(true, true, false)
            );
            let ExprKind::Cast {
                expr, cast_mode, ..
            } = &expression.kind
            else {
                panic!("explicit array CAST");
            };
            assert_eq!(*cast_mode, Some(mode));
            assert_eq!(domain_at(expr, &[0]), None);
            let ExprKind::FunctionCall { binding, args, .. } = &expr.kind else {
                panic!("original array literal owner");
            };
            assert_eq!(
                binding.function_id.as_str(),
                "builtin.scalar/__array_literal/v1"
            );
            assert_eq!(args.len(), 1);
            assert_eq!(
                args[0].value_type.logical_type(),
                novarocks_scalar_types::ValueLogicalType::Physical
            );
            let novarocks_functions::FunctionResultType::Scalar(result) =
                &binding.selected.result_type
            else {
                panic!("scalar");
            };
            assert_eq!(result, &expr.value_type);
        }
        // Both declarations belong to the ordinary outer CAST. Their source
        // constructors retain the original text and JSON domains separately.
        let sql = "select CAST(['{}'] AS ARRAY<json>),CAST([json_parse('{}')] AS ARRAY<json>)";
        assert_eq!(
            output_domains(sql_catalog![Text, Collection, Json], sql),
            vec![Some(SqlType::Array(Box::new(SqlType::Json))); 2]
        );
        let expressions = output_expressions(sql);
        for (expression, source_domain) in expressions
            .into_iter()
            .zip([None, Some(novarocks_scalar_types::ValueLogicalType::Json)])
        {
            assert_eq!(
                domain_at(&expression, &[0]),
                Some(novarocks_scalar_types::ValueLogicalType::Json)
            );
            let ExprKind::Cast {
                expr, cast_mode, ..
            } = &expression.kind
            else {
                panic!("ordinary outer array CAST");
            };
            assert_eq!(
                *cast_mode,
                Some(novarocks_scalar_types::TrinoCastMode::Explicit)
            );
            assert_eq!(domain_at(expr, &[0]), source_domain);
            let ExprKind::FunctionCall { binding, .. } = &expr.kind else {
                panic!("original independent constructor");
            };
            let novarocks_functions::FunctionResultType::Scalar(result) =
                &binding.selected.result_type
            else {
                panic!("scalar")
            };
            assert_eq!(result, &expr.value_type);
            let DataType::List(item) = expression.value_type.data_type() else {
                panic!("list")
            };
            assert_eq!(item.data_type(), &DataType::LargeBinary);
            assert!(item.metadata().as_arc().is_none());
        }
    }

    fn domain_at(
        expression: &TypedExpr,
        path: &[usize],
    ) -> Option<novarocks_scalar_types::ValueLogicalType> {
        let mut value = expression.value_type.value_type();
        for &index in path {
            value = value.child_type_at(index).expect("actual semantic child");
        }
        value.domain()
    }

    fn typed_row_fixture(value: TypedExpr) -> (AnalyzerContext<'static>, AnalyzerScope, TypedExpr) {
        let factory = Rc::new(RefCell::new(ColumnRefFactory::new()));
        let scope = AnalyzerScope::new(factory.clone());
        let context = context(factory);
        let call = context
            .type_scalar_call(
                novarocks_expression::typing::NodeShape::Row { fields: None },
                vec![value],
                Span::new(0, 0),
            )
            .unwrap();
        let bound = TypedExpr {
            value_type: call.value_type().clone(),
            kind: ExprKind::FunctionCall {
                name: "row".to_owned(),
                args: call.args.into(),
                distinct: false,
                volatility: call.binding.semantics.volatility,
                binding: call.binding,
            },
        };
        (context, scope, bound)
    }
    fn typed_list_source(json: bool, item_nullable: bool) -> TypedExpr {
        TypedExpr {
            kind: ExprKind::ColumnRef {
                column_id: crate::column_id::ColumnRefFactory::new().create(
                    None,
                    "source".into(),
                    crate::test_value_types::string_list(item_nullable, json, false),
                ),
                qualifier: None,
                column: "source".into(),
            },
            value_type: crate::test_value_types::string_list(item_nullable, json, false),
        }
    }

    #[test]
    fn typed_wrapper_selected_full_binding_is_the_only_domain_author() {
        for json in [false, true] {
            let source = typed_list_source(json, false);
            let (context, scope, bound) = typed_row_fixture(source.clone());
            let before = bound.clone();
            let adapted = context
                .adapt_bound_output_domains(bound, None, &scope, Span::new(0, 0))
                .unwrap();
            assert_eq!(adapted.value_type, before.value_type);
            let ExprKind::FunctionCall { binding, args, .. } = &adapted.kind else {
                panic!("original call");
            };
            let ExprKind::FunctionCall {
                binding: original, ..
            } = &before.kind
            else {
                panic!("original selection");
            };
            assert_eq!(binding.resolved(), original.resolved());
            assert_eq!(args[0].value_type, source.value_type);
            let child = adapted
                .value_type
                .value_type()
                .child_type_at(0)
                .unwrap()
                .child_type_at(0)
                .unwrap();
            assert_eq!(
                child.domain(),
                json.then_some(novarocks_scalar_types::ValueLogicalType::Json)
            );
            assert!(!child.nullable());
            let DataType::Struct(fields) = adapted.value_type.data_type() else {
                panic!("row");
            };
            let DataType::List(item) = fields[0].data_type() else {
                panic!("list");
            };
            assert_eq!(item.name(), "item");
            assert!(item.metadata().as_arc().is_none());
        }
    }

    #[test]
    fn typed_wrapper_rejects_actual_domain_child_null_and_selected_result_drift() {
        let (context, scope, bound) = typed_row_fixture(typed_list_source(true, false));
        for replacement in [
            crate::test_value_types::string_list(false, false, false),
            crate::test_value_types::string_list(true, true, false),
        ] {
            let mut changed = bound.clone();
            let ExprKind::FunctionCall { args, .. } = &mut changed.kind else {
                panic!("row");
            };
            args[0].value_type = replacement;
            assert!(
                context
                    .adapt_bound_output_domains(changed, None, &scope, Span::new(0, 0))
                    .unwrap_err()
                    .to_string()
                    .contains("complete selected binding")
            );
        }
        let mut changed = bound.clone();
        changed.value_type = changed
            .value_type
            .with_nullable(!changed.value_type.nullable())
            .unwrap();
        assert!(
            context
                .adapt_bound_output_domains(changed, None, &scope, Span::new(0, 0))
                .unwrap_err()
                .to_string()
                .contains("wrapper result")
        );
    }

    #[test]
    fn m07_scalar_catalog_domains_survive_projection_cte_and_union() {
        assert_eq!(
            output_domains(sql_catalog![Identity], "select j,h,b,s,v,a,m,r from t"),
            vec![
                Some(SqlType::Json),
                Some(SqlType::Hll),
                Some(SqlType::Bitmap),
                Some(SqlType::String),
                Some(SqlType::Variant),
                Some(SqlType::Array(Box::new(SqlType::Json))),
                Some(SqlType::Map(
                    Box::new(SqlType::String),
                    Box::new(SqlType::Hll)
                )),
                Some(SqlType::Struct(vec![
                    ("json".into(), SqlType::Json),
                    ("bitmap".into(), SqlType::Bitmap),
                ])),
            ]
        );
        assert_eq!(
            output_domains(
                sql_catalog![Identity],
                "with q as (select h as x from t) select x from q"
            ),
            vec![Some(SqlType::Hll)]
        );
        assert_eq!(
            output_domains(
                sql_catalog![Identity],
                "select h from t union all select h from t"
            ),
            vec![Some(SqlType::Hll)]
        );
        assert_eq!(
            output_domains(
                sql_catalog![Identity],
                "select null union all select b from t"
            ),
            vec![Some(SqlType::Bitmap)]
        );
        let error = super::super::analyze(
            sql_catalog![Identity],
            &query("select h from t union all select b from t"),
            &Catalog,
            "db",
        )
        .unwrap_err();
        assert_eq!(
            error.kind(),
            crate::analyze_error::AnalyzeErrorKind::TypeMismatch
        );
    }

    #[test]
    fn m07_scalar_bound_conditionals_keep_only_homogeneous_returned_domains() {
        assert_eq!(
            output_domains(
                sql_catalog![Value, Json],
                "select coalesce(j,null),ifnull(null,h),ifnull(b,null),if(true,h,null),case when true then h else null end from t"
            ),
            vec![
                Some(SqlType::Json),
                Some(SqlType::Hll),
                Some(SqlType::Bitmap),
                Some(SqlType::Hll),
                Some(SqlType::Hll)
            ]
        );
        assert_eq!(
            output_domains(
                sql_catalog![Value, Json],
                "select coalesce(v,v),ifnull(a,null),case when true then b else b end,coalesce(m,m),if(true,r,r) from t"
            ),
            vec![
                Some(SqlType::Variant),
                Some(SqlType::Array(Box::new(SqlType::Json))),
                Some(SqlType::Bitmap),
                Some(SqlType::Map(
                    Box::new(SqlType::String),
                    Box::new(SqlType::Hll)
                )),
                Some(SqlType::Struct(vec![
                    ("json".into(), SqlType::Json),
                    ("bitmap".into(), SqlType::Bitmap),
                ])),
            ]
        );
        assert_eq!(
            output_domains(
                sql_catalog![Value, Json],
                "select coalesce(null,json_parse('null')),if(false,null,json_object('k':1 RETURNING JSON)),case when true then null else json_parse('null') end"
            ),
            vec![Some(SqlType::Json); 3]
        );
        assert_eq!(
            output_domains(
                sql_catalog![Value, Json],
                "select coalesce(null,null),case when true then null else null end"
            ),
            vec![None, None]
        );
    }

    #[test]
    fn m07_scalar_mixed_domains_refuse_coercion_and_keep_explicit_json_identity() {
        use crate::analyze_error::AnalyzeErrorKind;
        let error = super::super::analyze(
            sql_catalog![Value, Json],
            &query("select if(true,h,b) from t"),
            &Catalog,
            "db",
        )
        .unwrap_err();
        assert!(
            error.to_string().contains("no matching declared overload"),
            "{error}"
        );
        for sql in [
            "select case when true then h else b end from t",
            "select coalesce(j,s) from t",
            "select cast(h as varbinary) from t",
        ] {
            let error =
                super::super::analyze(sql_catalog![Value, Json], &query(sql), &Catalog, "db")
                    .unwrap_err();
            assert_eq!(
                error.kind(),
                AnalyzeErrorKind::TypeMismatch,
                "{sql}: {error}"
            );
        }
        assert_eq!(
            output_domains(
                sql_catalog![Value, Json],
                "select cast(j as varchar),cast(s as json),cast(j as json),coalesce(cast(j as json),null) from t"
            ),
            vec![
                Some(SqlType::String),
                Some(SqlType::Json),
                Some(SqlType::Json),
                Some(SqlType::Json)
            ]
        );

        let value = output_expressions("select cast('plain' as json)").remove(0);
        assert_eq!(
            value.value_type.logical_type(),
            novarocks_scalar_types::ValueLogicalType::Json
        );
        let ExprKind::Cast {
            expr, cast_mode, ..
        } = &value.kind
        else {
            panic!("expected the explicitly authored JSON conversion");
        };
        assert_eq!(
            *cast_mode,
            Some(novarocks_scalar_types::TrinoCastMode::Explicit)
        );
        assert_eq!(
            expr.value_type.logical_type(),
            novarocks_scalar_types::ValueLogicalType::Physical
        );

        let parsed = output_expressions("select json_parse('{}')").remove(0);
        assert_eq!(
            parsed.value_type.logical_type(),
            novarocks_scalar_types::ValueLogicalType::Json
        );
        let ExprKind::FunctionCall { binding, .. } = &parsed.kind else {
            panic!("real JSON parser owner");
        };
        assert_eq!(binding.function_id.as_str(), "builtin.scalar/json_parse/v1");
    }

    #[test]
    fn m07_scalar_nullif_comparator_does_not_supply_the_returned_domain() {
        use novarocks_scalar_types::ValueLogicalType;

        for sql in [
            "select nullif(h,b) from t",
            "select nullif(j,s) from t",
            "select nullif(s,j) from t",
            "select nullif(h,h) from t",
        ] {
            let error = super::super::analyze(sql_catalog![Value], &query(sql), &Catalog, "db")
                .unwrap_err();
            assert!(
                error.to_string().contains("no matching declared overload"),
                "{sql}: {error}"
            );
        }
        let json = (DataType::LargeBinary, ValueLogicalType::Json);
        let unknown = (DataType::Null, ValueLogicalType::Physical);
        for (sql, (left_carrier, left_domain), left_nullable, (right_carrier, right_domain)) in [
            (
                "select nullif(j,j) from t",
                json.clone(),
                true,
                json.clone(),
            ),
            (
                "select nullif(null,j) from t",
                unknown.clone(),
                true,
                json.clone(),
            ),
            (
                "select nullif(JSON '1.00', JSON '1')",
                json.clone(),
                false,
                json,
            ),
            (
                "select nullif(null,bigint '1')",
                unknown,
                true,
                (DataType::Int64, ValueLogicalType::Physical),
            ),
        ] {
            let expression = output_expressions(sql).remove(0);
            let ExprKind::FunctionCall { binding, args, .. } = &expression.kind else {
                panic!("the original NULLIF call for {sql}");
            };
            assert_eq!(binding.function_id.as_str(), "builtin.scalar/nullif/v1");
            let novarocks_functions::FunctionResultType::Scalar(result) =
                &binding.selected.result_type
            else {
                panic!("the NULLIF scalar result for {sql}");
            };
            let [left, right] = args.as_slice() else {
                panic!("both original NULLIF arguments for {sql}");
            };
            assert_eq!(left.value_type.data_type(), &left_carrier, "{sql}");
            assert_eq!(left.value_type.logical_type(), left_domain, "{sql}");
            assert_eq!(left.value_type.nullable(), left_nullable, "{sql}");
            assert_eq!(right.value_type.data_type(), &right_carrier, "{sql}");
            assert_eq!(right.value_type.logical_type(), right_domain, "{sql}");
            assert_eq!(
                *result,
                left.value_type.with_nullable(true).unwrap(),
                "{sql}"
            );
            assert_eq!(result, &expression.value_type, "{sql}");
            if left_carrier == DataType::Null {
                assert!(
                    super::super::value_conversion::constant_is_null(
                        left,
                        crate::constant::test_constant_policy(),
                        fixture_control()
                    )
                    .unwrap()
                );
            }
        }
    }

    #[test]
    fn m07_scalar_shadowed_spelling_cannot_use_builtin_value_preservation() {
        let mut expression = output_expressions("select coalesce(j,null) from t").remove(0);
        let ExprKind::FunctionCall { binding, args, .. } = &mut expression.kind else {
            panic!("call");
        };
        let original = binding.resolved().clone();
        let mut changed = original.clone();
        changed.function_id =
            novarocks_functions::FunctionId::try_new("test.shadow/coalesce/v1").unwrap();
        let control = fixture_control();
        let arguments = args
            .iter()
            .map(|arg| {
                crate::analysis::function_argument(
                    arg,
                    crate::constant::test_constant_policy(),
                    control,
                )
                .unwrap()
            })
            .collect::<Vec<_>>();
        let request = novarocks_functions::FunctionBindingRequest {
            arguments: &arguments,
            logical_argument_count: arguments.len(),
            expected_result_type: None,
        };
        assert!(
            test_metadata![Value]
                .clone()
                .validate_bound(&changed, request, control)
                .is_err()
        );
        assert!(
            test_metadata![Value]
                .clone()
                .validate_bound(&original, request, control)
                .is_ok()
        );
        let factory = Rc::new(RefCell::new(ColumnRefFactory::new()));
        let scope = AnalyzerScope::new(factory.clone());
        assert_eq!(
            context(factory)
                .logical_output_type(None, &expression, &scope)
                .unwrap(),
            Some(SqlType::Json)
        );
    }

    #[test]
    fn m07_scalar_implicit_offset_adaptation_preserves_authority_but_family_change_clears_it() {
        let factory = Rc::new(RefCell::new(ColumnRefFactory::new()));
        let scope = AnalyzerScope::new(factory.clone());
        let context = context(factory);
        let json = novarocks_scalar_types::FunctionValueType::try_with_logical_type(
            DataType::LargeBinary,
            true,
            novarocks_scalar_types::ValueLogicalType::Json,
        )
        .unwrap();
        let expression = TypedExpr {
            kind: ExprKind::ColumnRef {
                column_id: crate::column_id::ColumnId::UNSET,
                qualifier: None,
                column: "j".into(),
            },
            value_type: json,
        };
        assert_eq!(
            context
                .logical_output_type(None, &expression, &scope)
                .unwrap(),
            Some(SqlType::Json)
        );
        for target in [DataType::Utf8, DataType::LargeUtf8] {
            assert!(
                novarocks_scalar_types::FunctionValueType::try_with_logical_type(
                    target.clone(),
                    true,
                    novarocks_scalar_types::ValueLogicalType::Json
                )
                .is_err()
            );
            let expression = TypedExpr {
                kind: ExprKind::ColumnRef {
                    column_id: crate::column_id::ColumnId::UNSET,
                    qualifier: None,
                    column: "s".into(),
                },
                value_type: novarocks_scalar_types::FunctionValueType::new(target, true),
            };
            assert_eq!(
                context
                    .logical_output_type(None, &expression, &scope)
                    .unwrap(),
                Some(SqlType::String)
            );
        }
        assert_eq!(
            output_domains(sql_catalog![Identity], "select cast(j as varchar),j from t"),
            vec![Some(SqlType::String), Some(SqlType::Json)]
        );
        assert_opaque_binary_cast_rejected("select cast(h as varbinary) from t");
    }

    fn assert_opaque_binary_cast_rejected(sql: &str) {
        let error =
            super::super::analyze(sql_catalog![Identity], &query(sql), &Catalog, "db").unwrap_err();
        assert_eq!(
            error.kind(),
            crate::analyze_error::AnalyzeErrorKind::TypeMismatch,
            "{sql}: {error}"
        );
        assert!(
            error
                .message()
                .contains("source and target have no legal Trino conversion"),
            "{sql}: {error}"
        );
    }

    fn output_expressions(sql: &str) -> Vec<TypedExpr> {
        let (query, _, _) = super::super::analyze(
            sql_catalog![Text, Collection, Value, Conversion, Json, Window],
            &query(sql),
            &Catalog,
            "db",
        )
        .unwrap();
        let crate::analysis::QueryBody::Select(select) = query.body else {
            panic!("expected select")
        };
        select
            .projection
            .into_iter()
            .map(|item| item.expr)
            .collect()
    }

    fn original_window(expression: &TypedExpr) -> &TypedExpr {
        match &expression.kind {
            ExprKind::Cast { expr, .. } => original_window(expr),
            ExprKind::WindowCall { .. } => expression,
            _ => panic!("expected selected window"),
        }
    }

    #[test]
    fn m07_window_value_domains_follow_all_actual_value_suppliers() {
        assert_eq!(
            output_domains(
                sql_catalog![Window],
                "select first_value(j) over (),last_value(h) over (),first_value(b) over (),last_value(v) over (),first_value(o) over (),last_value(p) over (),lead(j,1,j) over (order by 1),lag(j,1,null) over (order by 1) from t"
            ),
            vec![
                Some(SqlType::Json),
                Some(SqlType::Hll),
                Some(SqlType::Bitmap),
                Some(SqlType::Variant),
                Some(SqlType::Object),
                Some(SqlType::Percentile),
                Some(SqlType::Json),
                Some(SqlType::Json)
            ]
        );
        for sql in [
            "select lead(j,1,s) over (order by 1) from t",
            "select lead(h,1,b) over (order by 1) from t",
        ] {
            let error = super::super::analyze(sql_catalog![Window], &query(sql), &Catalog, "db")
                .unwrap_err();
            assert_eq!(
                error.kind(),
                crate::analyze_error::AnalyzeErrorKind::TypeMismatch
            );
        }
        // The offset is a control operand, not a supplier of the result value.
        assert_eq!(
            output_domains(
                sql_catalog![Window],
                "select lead(j,2) over (order by 1),lag(h,2) over (order by 1) from t"
            ),
            vec![Some(SqlType::Json), Some(SqlType::Hll)]
        );
    }

    #[test]
    fn m07_window_nested_value_identity_preserves_shape_and_null_siblings() {
        let sql = "with q as (select [b] as b from t) select first_value(b) over (),last_value(b) over (),lead(b,1,b) over (order by 1),lag(b,1,null) over (order by 1) from q";
        assert_eq!(
            output_domains(sql_catalog![Collection, Json, Window], sql),
            vec![Some(SqlType::Array(Box::new(SqlType::Bitmap))); 4]
        );
        for expression in output_expressions(sql) {
            let selected = original_window(&expression);
            let ExprKind::WindowCall {
                binding,
                args,
                aggregate_binding,
                ..
            } = &selected.kind
            else {
                unreachable!()
            };
            assert!(aggregate_binding.is_none());
            assert_eq!(binding.kind, novarocks_functions::FunctionKind::Window);
            let novarocks_functions::FunctionResultType::Scalar(result) =
                &binding.selected.result_type
            else {
                panic!("scalar selection")
            };
            assert_eq!(result.data_type(), selected.value_type.data_type());
            let DataType::List(output) = &expression.value_type.data_type() else {
                panic!("list output")
            };
            let DataType::List(input) = &args[0].value_type.data_type() else {
                panic!("list input")
            };
            assert_eq!(output.name(), input.name());
            assert_eq!(output.is_nullable(), input.is_nullable());
            assert_eq!(output.data_type(), input.data_type());
            assert!(output.metadata().as_arc().is_none());
            assert_eq!(
                domain_at(&expression, &[0]),
                Some(novarocks_scalar_types::ValueLogicalType::Bitmap)
            );
        }
        let expression =
            output_expressions("select first_value(row(null,b)) over () from t").remove(0);
        let DataType::Struct(fields) = &expression.value_type.data_type() else {
            panic!("struct output")
        };
        assert_eq!(fields[0].data_type(), &DataType::Null);
        assert!(fields.iter().all(|field| field.name().is_empty()));
        assert!(fields[1].metadata().as_arc().is_none());
        assert_eq!(
            domain_at(&expression, &[1]),
            Some(novarocks_scalar_types::ValueLogicalType::Bitmap)
        );
        assert_eq!(
            output_domains(
                sql_catalog![Collection, Json, Window],
                "select first_value(row(null,b)) over () from t"
            ),
            vec![None]
        );
        let sql = "with q as (select [json_parse('{}')] as j) select lead(j,1,j) over (order by 1) from q";
        let expression = output_expressions(sql).remove(0);
        let ExprKind::WindowCall { binding, args, .. } = &original_window(&expression).kind else {
            panic!("actual window");
        };
        let novarocks_functions::FunctionResultType::Scalar(result) = &binding.selected.result_type
        else {
            panic!("scalar");
        };
        assert_eq!(&expression.value_type, result);
        assert_eq!(
            domain_at(&expression, &[0]),
            Some(novarocks_scalar_types::ValueLogicalType::Json)
        );
        for (actual, formal) in args.iter().zip(binding.selected.argument_types.iter()) {
            let novarocks_functions::FunctionArgumentType::Value(formal) = formal else {
                panic!("actual value argument");
            };
            assert!(
                actual
                    .value_type
                    .fits_physical_binding_observed(formal, || Ok::<(), std::convert::Infallible>(
                        ()
                    ))
                    .unwrap()
            );
        }
        assert_eq!(
            output_domains(sql_catalog![Collection, Json, Window], sql),
            vec![Some(SqlType::Array(Box::new(SqlType::Json)))]
        );
    }

    #[test]
    fn m07_window_cast_defaults_keep_json_and_variant_identity() {
        assert_eq!(
            output_domains(
                sql_catalog![Collection, Window],
                "select lead(j,1,cast(null as json)) over (order by 1),lag(j,1,cast(null as json)) over (order by 1) from t"
            ),
            vec![Some(SqlType::Json); 2]
        );
        assert_eq!(
            output_domains(
                sql_catalog![Collection, Window],
                "select lead(j,1,cast(j as json)) over (order by 1),lag(j,1,cast(j as json)) over (order by 1),first_value(cast(j as json)) over () from t"
            ),
            vec![Some(SqlType::Json); 3]
        );
        for sql in [
            "select lead(v,1,cast(null as variant)) over (order by 1) from t",
            "select lag(v,1,cast(v as variant)) over (order by 1) from t",
            "select first_value(cast(X'AB01' as variant)) over ()",
            "select first_value(cast(cast(X'AB01' as varbinary) as variant)) over ()",
        ] {
            assert_eq!(
                output_domains(sql_catalog![Collection, Window], sql),
                vec![Some(SqlType::Variant)],
                "{sql}"
            );
        }
        // A NULL default cannot erase a known sibling in a partial Struct or
        // a nested Map value. SqlType has no complete Null-bearing counterpart.
        let sql = "with q as (select row(null,map(ARRAY['k'],ARRAY[b])) as r from t) select lead(r,1,null) over (order by 1),lag(r,1,null) over (order by 1) from q";
        for expression in output_expressions(sql) {
            let ExprKind::WindowCall { args, .. } = &original_window(&expression).kind else {
                unreachable!()
            };
            let DataType::Struct(fields) = &expression.value_type.data_type() else {
                panic!("struct result")
            };
            assert_eq!(fields[0].data_type(), &DataType::Null);
            let DataType::Map(entries, sorted) = fields[1].data_type() else {
                panic!("map sibling")
            };
            let DataType::Struct(input) = &args[0].value_type.data_type() else {
                panic!("struct input")
            };
            let DataType::Map(input_entries, input_sorted) = input[1].data_type() else {
                panic!("map input")
            };
            assert_eq!(sorted, input_sorted);
            assert_eq!(entries.name(), input_entries.name());
            assert_eq!(entries.is_nullable(), input_entries.is_nullable());
            let DataType::Struct(map_fields) = entries.data_type() else {
                panic!("map entries")
            };
            let DataType::Struct(input_fields) = input_entries.data_type() else {
                panic!("input entries")
            };
            assert_eq!(map_fields.len(), 2);
            for (actual, input) in map_fields.iter().zip(input_fields) {
                assert_eq!(actual.name(), input.name());
                assert_eq!(actual.is_nullable(), input.is_nullable());
                assert_eq!(actual.data_type(), input.data_type());
            }
            assert!(map_fields[1].metadata().as_arc().is_none());
            assert_eq!(
                domain_at(&expression, &[1, 1]),
                Some(novarocks_scalar_types::ValueLogicalType::Bitmap)
            );
        }
        assert_eq!(
            output_domains(sql_catalog![Collection, Window], sql),
            vec![None; 2]
        );
    }

    #[test]
    fn m07_public_variant_cast_keeps_nominal_result_from_each_supported_source() {
        for sql in [
            "select cast(v as variant) from t",
            "select cast((v) as variant) from t",
            "select cast(s as variant) from t",
            "select cast(j as variant) from t",
            "select cast(X'AB01' as variant)",
            "select cast(cast(X'AB01' as varbinary) as variant)",
            "select cast(cast(v as varbinary) as variant) from t",
        ] {
            assert_eq!(
                output_domains(sql_catalog![Identity], sql),
                vec![Some(SqlType::Variant)],
                "{sql}"
            );
        }
        assert_eq!(
            output_domains(
                sql_catalog![Identity],
                "select v,cast(j as json),cast(s as json) from t"
            ),
            vec![
                Some(SqlType::Variant),
                Some(SqlType::Json),
                Some(SqlType::Json)
            ]
        );
    }

    #[test]
    fn m07_window_value_domains_require_exact_selected_binding_and_carrier() {
        let original = output_expressions("select first_value(json_parse('{}')) over ()").remove(0);
        let (binding, args) = match &original.kind {
            ExprKind::FunctionCall { binding, args, .. }
            | ExprKind::WindowCall { binding, args, .. } => (binding, args),
            _ => panic!("complete call"),
        };
        let selection = binding.resolved().clone();
        let control = fixture_control();
        let arguments = args
            .iter()
            .map(|arg| {
                crate::analysis::function_argument(
                    arg,
                    crate::constant::test_constant_policy(),
                    control,
                )
                .unwrap()
            })
            .collect::<Vec<_>>();
        let request = novarocks_functions::FunctionBindingRequest {
            arguments: &arguments,
            logical_argument_count: arguments.len(),
            expected_result_type: None,
        };
        assert!(
            test_metadata![Json, Window]
                .clone()
                .validate_bound(&selection, request, control)
                .is_ok()
        );
        for change in 0..5 {
            let mut changed = selection.clone();
            match change {
                0 => {
                    changed.function_id =
                        novarocks_functions::FunctionId::try_new("test.shadow/complete/v1").unwrap()
                }
                1 => changed.kind = novarocks_functions::FunctionKind::Aggregate,
                2 => {
                    changed.selected.result_type = novarocks_functions::FunctionResultType::Scalar(
                        novarocks_scalar_types::FunctionValueType::new(DataType::Int32, true),
                    )
                }
                3 => changed.logical_argument_count = 0,
                _ => {
                    let novarocks_functions::FunctionResultType::Scalar(result) =
                        &mut changed.selected.result_type
                    else {
                        panic!("scalar");
                    };
                    *result = result.with_nullable(!result.nullable()).unwrap();
                }
            }
            assert!(
                test_metadata![Json, Window]
                    .clone()
                    .validate_bound(&changed, request, control)
                    .is_err(),
                "exact selected alteration {change}"
            );
        }
        let factory = Rc::new(RefCell::new(ColumnRefFactory::new()));
        let scope = AnalyzerScope::new(factory.clone());
        let adapted = context(factory)
            .adapt_bound_output_domains(original.clone(), None, &scope, Span::new(0, 0))
            .unwrap();
        assert_eq!(adapted.value_type, original.value_type);
        assert_eq!(
            format!("{:?}", adapted.kind),
            format!("{:?}", original.kind)
        );
    }

    #[test]
    fn typed_wrapper_keeps_original_formal_null_widening_and_refuses_inverse() {
        let mut nullable = typed_list_source(true, false);
        nullable.value_type = nullable.value_type.with_nullable(true).unwrap();
        let (context, scope, mut bound) = typed_row_fixture(nullable);
        let before = bound.value_type.clone();
        let ExprKind::FunctionCall { args, .. } = &mut bound.kind else {
            panic!("row");
        };
        args[0].value_type = args[0].value_type.with_nullable(false).unwrap();
        assert_eq!(
            context
                .adapt_bound_output_domains(bound, None, &scope, Span::new(0, 0))
                .unwrap()
                .value_type,
            before
        );
        let (context, scope, mut bound) = typed_row_fixture(typed_list_source(true, false));
        let ExprKind::FunctionCall { args, .. } = &mut bound.kind else {
            panic!("row");
        };
        args[0].value_type = args[0].value_type.with_nullable(true).unwrap();
        assert!(
            context
                .adapt_bound_output_domains(bound, None, &scope, Span::new(0, 0))
                .unwrap_err()
                .to_string()
                .contains("complete selected binding")
        );
    }

    #[test]
    fn typed_wrapper_keeps_actual_sql_cancellation_and_deadline_without_tail() {
        use crate::compiler::{SqlCancellationObservation, SqlCompileControl};
        use novarocks_scalar_types::CompileControlError;
        use std::sync::atomic::{AtomicUsize, Ordering};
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
        let (_, scope, bound) = typed_row_fixture(typed_list_source(true, false));
        let observation = Arc::new(Observation {
            polls: AtomicUsize::new(0),
            cancel_at: None,
        });
        let control = SqlCompileControl::new(None, observation.clone());
        let context =
            context_with_control(Rc::new(RefCell::new(ColumnRefFactory::new())), &control);
        context
            .adapt_bound_output_domains(bound.clone(), None, &scope, Span::new(0, 0))
            .unwrap();
        let baseline = observation.polls.load(Ordering::SeqCst);
        assert!(baseline >= 2);
        for at in 0..baseline {
            let observation = Arc::new(Observation {
                polls: AtomicUsize::new(0),
                cancel_at: Some(at),
            });
            let control = SqlCompileControl::new(None, observation.clone());
            let context =
                context_with_control(Rc::new(RefCell::new(ColumnRefFactory::new())), &control);
            let error = context
                .adapt_bound_output_domains(bound.clone(), None, &scope, Span::new(0, 0))
                .unwrap_err();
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
        let context =
            context_with_control(Rc::new(RefCell::new(ColumnRefFactory::new())), &control);
        let error = context
            .adapt_bound_output_domains(bound, None, &scope, Span::new(0, 0))
            .unwrap_err();
        assert_eq!(
            error.control_error(),
            Some(CompileControlError::DeadlineExceeded)
        );
        assert_eq!(observation.polls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn typed_display_projection_keeps_actual_sql_cancellation_and_deadline_without_tail() {
        use crate::compiler::{SqlCancellationObservation, SqlCompileControl};
        use novarocks_scalar_types::CompileControlError;
        use std::sync::atomic::{AtomicUsize, Ordering};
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
        let (_, scope, bound) = typed_row_fixture(typed_list_source(true, false));
        let observation = Arc::new(Observation {
            polls: AtomicUsize::new(0),
            cancel_at: None,
        });
        let control = SqlCompileControl::new(None, observation.clone());
        let context =
            context_with_control(Rc::new(RefCell::new(ColumnRefFactory::new())), &control);
        context.logical_output_type(None, &bound, &scope).unwrap();
        let baseline = observation.polls.load(Ordering::SeqCst);
        assert!(baseline >= 2);
        for at in 0..baseline {
            let observation = Arc::new(Observation {
                polls: AtomicUsize::new(0),
                cancel_at: Some(at),
            });
            let control = SqlCompileControl::new(None, observation.clone());
            let context =
                context_with_control(Rc::new(RefCell::new(ColumnRefFactory::new())), &control);
            let error = context
                .logical_output_type(None, &bound, &scope)
                .unwrap_err();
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
        let context =
            context_with_control(Rc::new(RefCell::new(ColumnRefFactory::new())), &control);
        let error = context
            .logical_output_type(None, &bound, &scope)
            .unwrap_err();
        assert_eq!(
            error.control_error(),
            Some(CompileControlError::DeadlineExceeded)
        );
        assert_eq!(observation.polls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn typed_wrapper_transparent_cast_cannot_wash_original_nominal_child() {
        let original = typed_list_source(true, false);
        let target = novarocks_scalar_types::FunctionValueType::new(
            original.value_type.data_type().clone(),
            false,
        );
        let coerced = TypedExpr {
            kind: ExprKind::Cast {
                cast_mode: None,
                expr: novarocks_sql_parser::ast::AstBox::new(original),
                target: target.data_type().clone(),
                decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
            },
            value_type: target,
        };
        let (context, scope, bound) = typed_row_fixture(coerced);
        let error = context
            .adapt_bound_output_domains(bound, None, &scope, Span::new(0, 0))
            .unwrap_err();
        assert!(
            error.to_string().contains("original nominal domain"),
            "{error}"
        );
    }

    #[test]
    fn typed_wrapper_keeps_genuine_explicit_json_to_text_conversion() {
        let expression =
            output_expressions("select row(cast(json_parse('{}') as varchar))").remove(0);
        let ExprKind::FunctionCall { binding, args, .. } = &expression.kind else {
            panic!("row");
        };
        let novarocks_functions::FunctionResultType::Scalar(result) = &binding.selected.result_type
        else {
            panic!("scalar");
        };
        assert_eq!(result, &expression.value_type);
        assert_eq!(
            args[0].value_type.logical_type(),
            novarocks_scalar_types::ValueLogicalType::Physical
        );
        assert_eq!(
            expression
                .value_type
                .value_type()
                .child_type_at(0)
                .unwrap()
                .domain(),
            None
        );
        let ExprKind::Cast {
            expr: original,
            cast_mode: Some(novarocks_scalar_types::TrinoCastMode::Explicit),
            target: DataType::Utf8View,
            ..
        } = &args[0].kind
        else {
            panic!("expected explicit JSON to VARCHAR CAST");
        };
        assert_eq!(
            original.value_type.logical_type(),
            novarocks_scalar_types::ValueLogicalType::Json
        );
        assert!(matches!(
            &original.kind,
            ExprKind::FunctionCall { binding, .. }
                if binding.function_id.as_str() == "builtin.scalar/json_parse/v1"
        ));
    }

    #[test]
    fn m07_window_partial_null_value_keeps_known_origin_through_internal_cast() {
        let original =
            output_expressions("select first_value(row(null,b)) over () from t").remove(0);
        let ExprKind::WindowCall { args, binding, .. } = &original_window(&original).kind else {
            panic!("window");
        };
        let before = binding.resolved().clone();
        let source = args[0].value_type.clone();
        let novarocks_functions::FunctionResultType::Scalar(result) = &binding.selected.result_type
        else {
            panic!("scalar");
        };
        assert_eq!(result, &original.value_type);
        let value = TypedExpr {
            kind: ExprKind::Cast {
                cast_mode: None,
                expr: novarocks_sql_parser::ast::AstBox::new(original.clone()),
                target: original.value_type.data_type().clone(),
                decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
            },
            value_type: original.value_type.clone(),
        };
        let factory = Rc::new(RefCell::new(ColumnRefFactory::new()));
        let scope = AnalyzerScope::new(factory.clone());
        let context = context(factory);
        let adapted = context
            .adapt_bound_output_domains(value, None, &scope, Span::new(0, 0))
            .unwrap();
        assert_eq!(
            context.logical_output_type(None, &adapted, &scope).unwrap(),
            None
        );
        let DataType::Struct(fields) = adapted.value_type.data_type() else {
            panic!("struct");
        };
        assert_eq!(fields[0].data_type(), &DataType::Null);
        assert!(fields[1].name().is_empty());
        assert!(fields[1].metadata().as_arc().is_none());
        assert_eq!(
            domain_at(&adapted, &[1]),
            Some(novarocks_scalar_types::ValueLogicalType::Bitmap)
        );
        let ExprKind::WindowCall { args, binding, .. } = &original_window(&adapted).kind else {
            panic!("window");
        };
        assert_eq!(binding.resolved(), &before);
        assert_eq!(args[0].value_type, source);
    }

    fn compile_scalar_proof(sql: &str, uses_catalog: bool) -> crate::compiler::SqlCompletedPlan {
        let installation = installation![Collection, Json, Window];

        use crate::compiler::{
            DEFAULT_COMPLETION_LIMITS, SessionOptimizerSettings, SqlCompileControl,
            SqlCompileIntent, SqlCompileProgress, SqlCompiler, SqlFinalPlanCompileRequest,
            SqlPlanningEnvironment, SqlSessionContext, SqlStatementInput,
        };
        use novarocks_physical_plan::{PipelineDopDomain, PlanVersionId};

        let request = SqlFinalPlanCompileRequest::new(
            PlanVersionId::try_new([17; 16]).unwrap(),
            SqlStatementInput::parsed_query(Box::new(query(sql))),
            SqlCompileIntent::Query,
            SqlSessionContext {
                sql_semantics: Default::default(),
                current_catalog: Some("iceberg".to_owned()),
                current_database: "db".to_owned(),
                optimizer_settings: SessionOptimizerSettings {
                    // This fixture supplies the original catalog, statistics and provider facts.
                    enable_materialized_view_rewrite: Some(false),
                    ..Default::default()
                },
            },
            SqlPlanningEnvironment::Distributed,
            crate::compiler::SqlFunctionCatalog::snapshot(installation.metadata()),
            installation.clone(),
            crate::constant::test_constant_policy(),
            SqlCompileControl::unbounded(),
            PipelineDopDomain {
                min: 1,
                max: 8,
                requires_power_of_two: true,
            },
            DEFAULT_COMPLETION_LIMITS,
        );
        if uses_catalog {
            return crate::compiler::complete_with_catalog_for_test(
                request,
                |need| {
                    let relation = need.relation();
                    let mut resolved = Catalog
                        .resolve_table_for_analysis(
                            Some(&relation.catalog),
                            &relation.namespace,
                            &relation.table,
                        )
                        .expect("signed fixture declaration");
                    // Retain the exact Catalog column types and supply a current
                    // data scan identity that can reach provider completion.
                    resolved.planner.source =
                        crate::compiler::mv_rewrite::test_data_scan_source_for(
                            &relation.catalog,
                            &relation.namespace,
                            &relation.table,
                        );
                    resolved
                },
                sql,
            );
        }
        let SqlCompileProgress::Complete(completed) =
            SqlCompiler::start(request.try_into_completion().unwrap(), fixture_control())
                .unwrap_or_else(|error| panic!("{sql}: {error}"))
        else {
            panic!("source-free scalar proof unexpectedly needs observations: {sql}");
        };
        completed
    }

    #[test]
    fn m07_window_final_compiler_scalar_proof_matches_the_frozen_output() {
        use novarocks_physical_plan::ResultValueDomain as D;
        use novarocks_scalar_types::{ValueKind as V, ValueLogicalType as L};
        for (sql, uses_catalog, domain, scalar) in [
            (
                "select first_value(json_parse('{}')) over ()",
                false,
                D::Json,
                V::Nominal(L::Json),
            ),
            (
                "select lead(json_parse('{}'),1,null) over (order by 1)",
                false,
                D::Json,
                V::Nominal(L::Json),
            ),
            (
                "select lag(json_parse('{}'),1,null) over (order by 1)",
                false,
                D::Json,
                V::Nominal(L::Json),
            ),
            (
                "select lead(cast('plain' as varchar),1,'fallback') over (order by 1)",
                false,
                D::Plain,
                V::String,
            ),
            (
                "select lag(cast(7 as bigint),1,2) over (order by 1)",
                false,
                D::Plain,
                V::Scalar(arrow::datatypes::DataType::Int64),
            ),
            (
                "select first_value(v) over () from t",
                true,
                D::Variant,
                V::Nominal(L::Variant),
            ),
            (
                "with q as (select v from t) select lead(v,1) over (order by 1) from q",
                true,
                D::Variant,
                V::Nominal(L::Variant),
            ),
            (
                "with q as (select v from t) select lag(v,1) over (order by 1) from q",
                true,
                D::Variant,
                V::Nominal(L::Variant),
            ),
        ] {
            let completed = compile_scalar_proof(sql, uses_catalog);
            let result = completed.plan().result_port().unwrap();
            assert_eq!(result.fields[0].domain, domain, "{sql}");
            let expected_domain = match domain {
                D::Json => novarocks_scalar_types::ValueLogicalType::Json,
                D::Bitmap => novarocks_scalar_types::ValueLogicalType::Bitmap,
                D::Hll => novarocks_scalar_types::ValueLogicalType::Hll,
                D::Variant => novarocks_scalar_types::ValueLogicalType::Variant,
                D::Plain => novarocks_scalar_types::ValueLogicalType::Physical,
                _ => panic!("unexpected regression domain"),
            };
            assert_eq!(
                result.fields[0].ty.logical_type(),
                expected_domain,
                "complete frozen Window output: {sql}"
            );
            assert_eq!(*result.fields[0].ty.value_type().kind(), scalar, "{sql}");
            novarocks_physical_plan::validate_plan(completed.plan()).unwrap();
        }
    }

    #[test]
    fn m07_projection_occurrences_retain_exact_binary_producer_witnesses() {
        for sql in [
            "select cast(b as varbinary) from t",
            "with q as (select p from t) select cast(p as varbinary) from q",
        ] {
            assert_opaque_binary_cast_rejected(sql);
        }
        for (sql, expected) in [
            (
                "select p,b,h from t",
                vec![
                    Some(SqlType::Percentile),
                    Some(SqlType::Bitmap),
                    Some(SqlType::Hll),
                ],
            ),
            (
                "select p as p,b as b,h as h from t",
                vec![
                    Some(SqlType::Percentile),
                    Some(SqlType::Bitmap),
                    Some(SqlType::Hll),
                ],
            ),
            (
                "with q as (select p as p from t) select p,p as again from q",
                vec![Some(SqlType::Percentile); 2],
            ),
            (
                "select b as b,b as again,X'AB01' as raw from t",
                vec![
                    Some(SqlType::Bitmap),
                    Some(SqlType::Bitmap),
                    Some(SqlType::Binary),
                ],
            ),
            (
                "with q as (select p as p,X'AB01' as raw from t) select raw,p from q",
                vec![Some(SqlType::Binary), Some(SqlType::Percentile)],
            ),
        ] {
            let (query, _, factory) =
                super::super::analyze(sql_catalog![Identity], &query(sql), &Catalog, "db").unwrap();
            assert_eq!(
                query
                    .output_columns
                    .iter()
                    .map(|column| factory.borrowed_logical_type(column.column_id).cloned())
                    .collect::<Vec<_>>(),
                expected,
                "{sql}",
            );
            for (column, expected) in query.output_columns.iter().zip(&expected) {
                let projected = crate::execution_value_type::sql_type_from_execution_value(
                    column.value_type.typed_binding(),
                )
                .unwrap();
                assert_eq!(
                    Some(projected),
                    *expected,
                    "complete authored result: {sql}"
                );
            }
        }
    }

    #[test]
    fn m07_scalar_exact_aggregate_and_window_producers_forward_domains() {
        assert_eq!(
            output_domains(
                sql_catalog![Window, Aggregate],
                "select any_value(b),any_value(h),any_value(p),any_value(b) from t"
            ),
            vec![
                Some(SqlType::Bitmap),
                Some(SqlType::Hll),
                Some(SqlType::Percentile),
                Some(SqlType::Bitmap)
            ]
        );
        assert_eq!(
            output_domains(
                sql_catalog![Window, Aggregate],
                "select first_value(b) over () from t"
            ),
            vec![Some(SqlType::Bitmap)]
        );
        assert_eq!(
            output_domains(
                sql_catalog![Window, Aggregate],
                "select array_agg(b),map_agg(cast(1 as bigint),h) from t"
            ),
            vec![
                Some(SqlType::Array(Box::new(SqlType::Bitmap))),
                Some(SqlType::Map(
                    Box::new(SqlType::BigInt),
                    Box::new(SqlType::Hll)
                ))
            ]
        );
    }

    #[test]
    fn m07_scalar_nested_wrappers_and_selectors_keep_exact_value_origins() {
        assert_eq!(
            output_domains(
                sql_catalog![Collection, Conversion],
                "select element_at([b,null],1),element_at(map(ARRAY[1], ARRAY[h]),1),element_at(map_values(map(ARRAY[1], ARRAY[p])),1),r.bitmap from t"
            ),
            vec![
                Some(SqlType::Bitmap),
                Some(SqlType::Hll),
                Some(SqlType::Percentile),
                Some(SqlType::Bitmap)
            ]
        );
        assert_eq!(
            output_domains(
                sql_catalog![Collection, Conversion],
                "select element_at(slice(ARRAY[h],1,1),1),element_at(ARRAY[b],1),element_at(map(ARRAY[cast(1 as bigint)],ARRAY[p]),1) from t"
            ),
            vec![
                Some(SqlType::Hll),
                Some(SqlType::Bitmap),
                Some(SqlType::Percentile)
            ]
        );
        assert_eq!(
            output_domains(
                sql_catalog![Collection, Conversion],
                "select element_at([o],1),element_at([p],1),element_at([v],1) from t"
            ),
            vec![
                Some(SqlType::Object),
                Some(SqlType::Percentile),
                Some(SqlType::Variant)
            ]
        );
    }

    #[test]
    fn m07_scalar_null_companion_retains_actual_null_and_independent_marker() {
        let expressions = output_expressions("select ROW(NULL,b),ROW(NULL,p) from t");
        use novarocks_scalar_types::ValueLogicalType;
        assert_eq!(expressions.len(), 2);
        for (expression, marker) in expressions
            .iter()
            .zip([ValueLogicalType::Bitmap, ValueLogicalType::Percentile])
        {
            let DataType::Struct(fields) = &expression.value_type.data_type() else {
                panic!("expected struct")
            };
            assert_eq!(fields[0].data_type(), &DataType::Null);
            assert_eq!(fields.len(), 2);
            assert!(fields.iter().all(|field| field.name().is_empty()));
            assert!(fields[1].metadata().as_arc().is_none());
            assert_eq!(domain_at(expression, &[1]), Some(marker));
        }
        // SqlType has no Null member. The exact actual fields carry this proof,
        // rather than a fabricated all-members SqlType or a plain opaque value.
        assert_eq!(
            output_domains(sql_catalog![Collection], "select row(null,b) from t"),
            vec![None]
        );
        assert_eq!(
            output_domains(sql_catalog![Collection], "select r.bitmap from t"),
            vec![Some(SqlType::Bitmap)]
        );
    }

    #[test]
    fn typed_scalar_wrapper_preserves_selected_full_result_without_output_adapter() {
        let expression = output_expressions("select [b,null] from t").remove(0);
        let ExprKind::FunctionCall { binding, args, .. } = &expression.kind else {
            panic!("selected original function");
        };
        assert_eq!(
            binding.function_id.as_str(),
            "builtin.scalar/__array_literal/v1"
        );
        let novarocks_functions::FunctionResultType::Scalar(result) = &binding.selected.result_type
        else {
            panic!("scalar result");
        };
        assert_eq!(result, &expression.value_type);
        let item = expression.value_type.value_type().child_type_at(0).unwrap();
        assert_eq!(
            item.domain(),
            Some(novarocks_scalar_types::ValueLogicalType::Bitmap)
        );
        assert!(item.nullable());
        assert_eq!(
            args[0].value_type.logical_type(),
            novarocks_scalar_types::ValueLogicalType::Bitmap
        );
        assert!(args[1].value_type.nullable());
        let DataType::List(field) = expression.value_type.data_type() else {
            panic!("list");
        };
        assert!(field.metadata().as_arc().is_none());
    }

    #[test]
    fn m07_scalar_wrapper_mixed_domains_clear_and_missing_source_markers_refuse() {
        let error = super::super::analyze(
            sql_catalog![Collection, Json],
            &query("select element_at([b,h],1) from t"),
            &Catalog,
            "db",
        )
        .unwrap_err();
        assert_eq!(
            error.kind(),
            crate::analyze_error::AnalyzeErrorKind::TypeMismatch
        );
        let mixed_error = super::super::analyze(
            sql_catalog![Collection, Json],
            &query("select element_at([json_parse('{}'),'plain'],1)"),
            &Catalog,
            "db",
        )
        .unwrap_err();
        assert_eq!(
            mixed_error.kind(),
            crate::analyze_error::AnalyzeErrorKind::TypeMismatch
        );
        // The catalog's explicit recursive declaration is the author even when
        // its external Arrow fields carry no execution-domain annotations.
        assert_eq!(
            output_domains(
                sql_catalog![Collection, Json],
                "select map_values(m),row(r) from t"
            ),
            vec![
                Some(SqlType::Array(Box::new(SqlType::Hll))),
                Some(SqlType::Struct(vec![(
                    String::new(),
                    SqlType::Struct(vec![
                        ("json".into(), SqlType::Json),
                        ("bitmap".into(), SqlType::Bitmap)
                    ])
                )]))
            ]
        );
        let error = super::super::analyze(
            sql_catalog![Collection, Json],
            &query("select cast(element_at([b],1) as varbinary) from t"),
            &Catalog,
            "db",
        )
        .unwrap_err();
        assert_eq!(
            error.kind(),
            crate::analyze_error::AnalyzeErrorKind::TypeMismatch
        );
    }

    #[test]
    fn m07_scalar_shadowed_wrapper_binding_cannot_project_child_domain() {
        let mut expression = output_expressions("select [b] from t").remove(0);
        let ExprKind::FunctionCall { binding, args, .. } = &mut expression.kind else {
            panic!("real complete call");
        };
        let original = binding.resolved().clone();
        let mut changed = original.clone();
        changed.function_id =
            novarocks_functions::FunctionId::try_new("test.shadow/__array_literal/v1").unwrap();
        let control = fixture_control();
        let arguments = args
            .iter()
            .map(|arg| {
                crate::analysis::function_argument(
                    arg,
                    crate::constant::test_constant_policy(),
                    control,
                )
                .unwrap()
            })
            .collect::<Vec<_>>();
        let request = novarocks_functions::FunctionBindingRequest {
            arguments: &arguments,
            logical_argument_count: arguments.len(),
            expected_result_type: None,
        };
        assert!(
            test_metadata![Collection]
                .clone()
                .validate_bound(&changed, request, control)
                .is_err()
        );
        assert!(
            test_metadata![Collection]
                .clone()
                .validate_bound(&original, request, control)
                .is_ok()
        );
        let factory = Rc::new(RefCell::new(ColumnRefFactory::new()));
        let scope = AnalyzerScope::new(factory.clone());
        assert_eq!(
            context(factory)
                .logical_output_type(None, &expression, &scope)
                .unwrap(),
            Some(SqlType::Array(Box::new(SqlType::Bitmap)))
        );
        assert_eq!(
            domain_at(&expression, &[0]),
            Some(novarocks_scalar_types::ValueLogicalType::Bitmap)
        );
    }

    fn original_transform(expression: &TypedExpr) -> &TypedExpr {
        let mut original = expression;
        while let ExprKind::Cast { expr, .. } = &original.kind {
            original = expr;
        }
        original
    }

    #[test]
    fn m07_container_transforms_forward_exact_leaf_domains() {
        assert_eq!(
            output_domains(
                sql_catalog![Collection, Json],
                "select element_at(flatten([[b]]),1),element_at(repeat(json_parse('{}'),2),1),element_at(__array_struct_subfield(ARRAY[r],'BITMAP'),1) from t"
            ),
            vec![
                Some(SqlType::Bitmap),
                Some(SqlType::Json),
                Some(SqlType::Bitmap)
            ]
        );
        let expressions = output_expressions(
            "select flatten([[json_parse('{}')]]),repeat(b,2),__array_struct_subfield(ARRAY[r],'JSON') from t",
        );
        for (expression, id, marker) in [
            (
                &expressions[0],
                "builtin.scalar/flatten/v1",
                novarocks_scalar_types::ValueLogicalType::Json,
            ),
            (
                &expressions[1],
                "builtin.scalar/repeat/v1",
                novarocks_scalar_types::ValueLogicalType::Bitmap,
            ),
            (
                &expressions[2],
                "builtin.scalar/__array_struct_subfield/v1",
                novarocks_scalar_types::ValueLogicalType::Json,
            ),
        ] {
            let ExprKind::FunctionCall { binding, .. } = &original_transform(expression).kind
            else {
                panic!("selected call");
            };
            assert_eq!(binding.function_id.as_str(), id);
            let novarocks_functions::FunctionResultType::Scalar(selected) =
                &binding.selected.result_type
            else {
                panic!("scalar selection");
            };
            assert_eq!(
                &selected.data_type(),
                &original_transform(expression).value_type.data_type()
            );
            let (DataType::List(actual), DataType::List(selected)) =
                (&expression.value_type.data_type(), &selected.data_type())
            else {
                panic!("List result");
            };
            assert_eq!(actual.name(), selected.name());
            assert_eq!(actual.is_nullable(), selected.is_nullable());
            assert!(actual.metadata().as_arc().is_none());
            assert_eq!(domain_at(expression, &[0]), Some(marker));
        }
    }

    #[test]
    fn m07_container_zip_preserves_selected_names_nullability_and_partial_null() {
        assert_eq!(
            output_domains(
                sql_catalog![Collection, Conversion, Json],
                "select zip([b],[json_parse('{}')]) from t"
            ),
            vec![Some(SqlType::Array(Box::new(SqlType::Struct(vec![
                (String::new(), SqlType::Bitmap),
                (String::new(), SqlType::Json),
            ]))))]
        );
        let sql = "select zip([row(null,b)],null) from t";
        assert_eq!(
            output_domains(sql_catalog![Collection, Conversion, Json], sql),
            vec![None]
        );
        let expression = output_expressions(sql).remove(0);
        let ExprKind::FunctionCall { binding, .. } = &original_transform(&expression).kind else {
            panic!("zip call");
        };
        let novarocks_functions::FunctionResultType::Scalar(selected) =
            &binding.selected.result_type
        else {
            panic!("scalar");
        };
        let (DataType::List(item), DataType::List(selected_item)) =
            (&expression.value_type.data_type(), &selected.data_type())
        else {
            panic!("List");
        };
        assert!(expression.value_type.nullable());
        assert!(selected.nullable());
        assert_eq!(item.name(), selected_item.name());
        assert!(!item.is_nullable());
        assert!(!selected_item.is_nullable());
        let (DataType::Struct(fields), DataType::Struct(selected_fields)) =
            (item.data_type(), selected_item.data_type())
        else {
            panic!("Struct");
        };
        assert_eq!(fields.len(), 2);
        for (field, selected) in fields.iter().zip(selected_fields) {
            assert!(field.name().is_empty());
            assert_eq!(field.name(), selected.name());
            assert_eq!(field.is_nullable(), selected.is_nullable());
            assert!(field.is_nullable());
        }
        assert_eq!(fields[1].data_type(), &DataType::Null);
        let DataType::Struct(children) = fields[0].data_type() else {
            panic!("partial source");
        };
        assert_eq!(children[0].data_type(), &DataType::Null);
        assert!(children[1].metadata().as_arc().is_none());
        assert_eq!(
            domain_at(&expression, &[0, 0, 1]),
            Some(novarocks_scalar_types::ValueLogicalType::Bitmap)
        );
    }

    #[test]
    fn m07_container_transforms_preserve_null_siblings_and_ordinary_values() {
        for sql in [
            "select flatten([[row(null,b)]]) from t",
            "select repeat(row(null,b),2) from t",
            "select ARRAY[ROW(NULL,b)] from t",
        ] {
            assert_eq!(output_domains(sql_catalog![Collection], sql), vec![None]);
            let expression = output_expressions(sql).remove(0);
            let DataType::List(item) = &expression.value_type.data_type() else {
                panic!("List");
            };
            let DataType::Struct(fields) = item.data_type() else {
                panic!("Struct");
            };
            assert_eq!(fields[0].data_type(), &DataType::Null);
            assert!(fields[1].metadata().as_arc().is_none());
            assert_eq!(
                domain_at(&expression, &[0, 1]),
                Some(novarocks_scalar_types::ValueLogicalType::Bitmap)
            );
        }
        for sql in [
            "select flatten([[1,2]])",
            "select repeat('plain',2)",
            "select zip([1],[2])",
        ] {
            let expression = output_expressions(sql).remove(0);
            let DataType::List(item) = &expression.value_type.data_type() else {
                panic!("ordinary List");
            };
            assert_eq!(
                novarocks_scalar_types::arrow_logical_type::logical_type_of_field(item),
                None
            );
        }
        let expression = output_expressions("select repeat(null,2)").remove(0);
        let DataType::List(item) = &expression.value_type.data_type() else {
            panic!("NULL List");
        };
        assert_eq!(item.data_type(), &DataType::Null);
    }

    #[test]
    fn m07_container_keeps_json_and_variant_casts() {
        let expression = output_expressions("select repeat(cast(null as json),2)").remove(0);
        let DataType::List(item) = expression.value_type.data_type() else {
            panic!("typed NULL List");
        };
        assert_eq!(item.data_type(), &DataType::LargeBinary);
        assert!(item.metadata().as_arc().is_none());
        assert_eq!(
            domain_at(&expression, &[0]),
            Some(novarocks_scalar_types::ValueLogicalType::Json)
        );
        assert_eq!(
            output_domains(
                sql_catalog![Collection],
                "select repeat(cast(j as json),2),element_at(repeat(cast(j as json),2),1) from t"
            ),
            vec![
                Some(SqlType::Array(Box::new(SqlType::Json))),
                Some(SqlType::Json)
            ],
        );
        for sql in [
            "select repeat(cast(null as variant),2)",
            "select repeat(cast(v as variant),2) from t",
            "select repeat(cast('x' as variant),2)",
        ] {
            assert_eq!(
                output_domains(sql_catalog![Collection], sql),
                vec![Some(SqlType::Array(Box::new(SqlType::Variant)))],
                "{sql}"
            );
        }
    }

    #[test]
    fn m07_container_transform_requires_selected_identity_kind_and_result() {
        let original = output_expressions("select repeat(b,2) from t").remove(0);
        let (binding, args) = match &original.kind {
            ExprKind::FunctionCall { binding, args, .. }
            | ExprKind::WindowCall { binding, args, .. } => (binding, args),
            _ => panic!("complete call"),
        };
        let selection = binding.resolved().clone();
        let control = fixture_control();
        let arguments = args
            .iter()
            .map(|arg| {
                crate::analysis::function_argument(
                    arg,
                    crate::constant::test_constant_policy(),
                    control,
                )
                .unwrap()
            })
            .collect::<Vec<_>>();
        let request = novarocks_functions::FunctionBindingRequest {
            arguments: &arguments,
            logical_argument_count: arguments.len(),
            expected_result_type: None,
        };
        assert!(
            test_metadata![Collection]
                .clone()
                .validate_bound(&selection, request, control)
                .is_ok()
        );
        for change in 0..5 {
            let mut changed = selection.clone();
            match change {
                0 => {
                    changed.function_id =
                        novarocks_functions::FunctionId::try_new("test.shadow/complete/v1").unwrap()
                }
                1 => changed.kind = novarocks_functions::FunctionKind::Aggregate,
                2 => {
                    changed.selected.result_type = novarocks_functions::FunctionResultType::Scalar(
                        novarocks_scalar_types::FunctionValueType::new(DataType::Int32, true),
                    )
                }
                3 => changed.logical_argument_count = 0,
                _ => {
                    let novarocks_functions::FunctionResultType::Scalar(result) =
                        &mut changed.selected.result_type
                    else {
                        panic!("scalar");
                    };
                    *result = result.with_nullable(!result.nullable()).unwrap();
                }
            }
            assert!(
                test_metadata![Collection]
                    .clone()
                    .validate_bound(&changed, request, control)
                    .is_err(),
                "exact selected alteration {change}"
            );
        }
        let factory = Rc::new(RefCell::new(ColumnRefFactory::new()));
        let scope = AnalyzerScope::new(factory.clone());
        let adapted = context(factory)
            .adapt_bound_output_domains(original.clone(), None, &scope, Span::new(0, 0))
            .unwrap();
        assert_eq!(adapted.value_type, original.value_type);
        assert_eq!(
            format!("{:?}", adapted.kind),
            format!("{:?}", original.kind)
        );
    }

    #[test]
    fn array_subfield_keeps_the_exact_selected_source_and_nominal_children() {
        let (resolved, _, factory) = super::super::analyze(
            sql_catalog![Collection],
            &query("SELECT __array_struct_subfield(ARRAY[r], 'JSON') FROM t"),
            &Catalog,
            "db",
        )
        .unwrap();
        let crate::analysis::QueryBody::Select(select) = resolved.body else {
            panic!("select")
        };
        let output = select.projection[0].expr.clone();
        let ExprKind::FunctionCall { binding, args, .. } = &output.kind else {
            panic!("selected subfield")
        };
        assert_eq!(
            binding.function_id.as_str(),
            "builtin.scalar/__array_struct_subfield/v1"
        );
        let novarocks_functions::FunctionResultType::Scalar(result) = &binding.selected.result_type
        else {
            panic!("scalar subfield result")
        };
        assert_eq!(result, &output.value_type);
        assert_eq!(
            domain_at(&output, &[0]),
            Some(novarocks_scalar_types::ValueLogicalType::Json)
        );
        assert_eq!(
            domain_at(&args[0], &[0, 0]),
            Some(novarocks_scalar_types::ValueLogicalType::Json)
        );
        assert_eq!(
            domain_at(&args[0], &[0, 1]),
            Some(novarocks_scalar_types::ValueLogicalType::Bitmap)
        );
        let original = binding.resolved().clone();
        let factory = Rc::new(RefCell::new(factory));
        let scope = AnalyzerScope::new(factory.clone());
        let validated = context(factory)
            .adapt_bound_output_domains(output.clone(), None, &scope, Span::new(0, 0))
            .unwrap();
        assert_eq!(validated.value_type, output.value_type);
        let ExprKind::FunctionCall { binding, .. } = &validated.kind else {
            panic!("original subfield")
        };
        assert_eq!(binding.resolved(), &original);
    }

    #[test]
    fn m07_container_final_compiler_scalar_proof_matches_exact_domains() {
        // The semantic transform tests above own flatten/repeat/zip rules.
        // Final compiler proofs use installed suppliers of the same exact
        // domains; declaration-only functions do not imply pure CPU presence.
        use novarocks_physical_plan::ResultValueDomain as D;
        use novarocks_scalar_types::{
            ValueField, ValueKind as V, ValueLogicalType as L, ValueTypeRef,
            ValueTypeStorageLifetime as Hold,
        };
        let item = |kind| ValueTypeRef::try_new(kind, true, Hold::pure()).unwrap();
        for (sql, uses_catalog, domain, scalar) in [
            (
                "select element_at([json_parse('{}')],1)",
                false,
                D::Json,
                V::Nominal(L::Json),
            ),
            (
                "select [json_parse('{}')]",
                false,
                D::Plain,
                V::List(item(V::Nominal(L::Json))),
            ),
            (
                "select [v] from t",
                true,
                D::Plain,
                V::List(item(V::Nominal(L::Variant))),
            ),
            (
                "select element_at([v],1) from t",
                true,
                D::Variant,
                V::Nominal(L::Variant),
            ),
            (
                "select [r] from t",
                true,
                D::Plain,
                V::List(item(V::Struct(Box::from([
                    ValueField::new("json", item(V::Nominal(L::Json)), Hold::pure()),
                    ValueField::new("bitmap", item(V::Nominal(L::Bitmap)), Hold::pure()),
                ])))),
            ),
        ] {
            let completed = compile_scalar_proof(sql, uses_catalog);
            let result = completed.plan().result_port().unwrap();
            assert_eq!(result.fields[0].domain, domain, "{sql}");
            assert_eq!(*result.fields[0].ty.value_type().kind(), scalar, "{sql}");
            novarocks_physical_plan::validate_plan(completed.plan()).unwrap();
        }
    }
    #[test]
    fn structure_projection_case_collisions_fail_at_analysis_and_unique_case_keeps_domain() {
        let direct =
            r#"SELECT s.id FROM (SELECT CAST(ROW(1,2) AS ROW("ID" INTEGER,"id" INTEGER)) s) t"#;
        let error = super::super::analyze(sql_catalog![Collection], &query(direct), &Catalog, "db")
            .unwrap_err();
        assert_eq!(
            error.kind(),
            crate::analyze_error::AnalyzeErrorKind::AmbiguousName
        );

        let mapped = r#"SELECT __array_struct_subfield(ARRAY[CAST(ROW(1,2) AS ROW("ID" INTEGER,"id" INTEGER))],'id')"#;
        let error = super::super::analyze(sql_catalog![Collection], &query(mapped), &Catalog, "db")
            .unwrap_err();
        assert!(error.message().contains("ambiguous"), "{mapped}: {error}");
        let expression =
            output_expressions("SELECT __array_struct_subfield(ARRAY[r],'bItMaP') FROM t")
                .remove(0);
        assert_eq!(
            domain_at(&expression, &[0]),
            Some(novarocks_scalar_types::ValueLogicalType::Bitmap)
        );
    }
}
