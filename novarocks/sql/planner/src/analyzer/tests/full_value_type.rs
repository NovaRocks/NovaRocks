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

use std::cell::RefCell;
use std::num::{NonZeroU32, NonZeroU64};
use std::rc::Rc;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Fields};
use novarocks_catalog_types::schema::{ColumnDef, SqlType};
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, FunctionValueType, PureCompileControl, TrinoCastMode,
    ValueLogicalType,
};

use super::super::{helpers, scope::AnalyzerScope};
use crate::analysis::{ExprKind, QueryBody};
use crate::catalog::PlannerTableProvider;
use crate::column_id::ColumnRefFactory;

fn column(name: &str, carrier: DataType, logical: Option<SqlType>) -> ColumnDef {
    ColumnDef {
        name: name.into(),
        data_type: carrier,
        nullable: false,
        write_default: None,
        logical_type: logical,
    }
}

struct SourceCatalog;
impl PlannerTableProvider for SourceCatalog {
    fn resolve_table_for_analysis(
        &self,
        catalog: Option<&str>,
        database: &str,
        table: &str,
    ) -> Result<crate::catalog::ResolvedAnalyzerTable, String> {
        use crate::binding::{SqlTableBindingId, SqlTableBindingScopeId};
        use crate::planner::table::{
            ScanSource, SqlScanKind, SqlScanSource, SqlTableIdentity, SqlTableVersionSelector,
            TableDef,
        };
        let columns = vec![
            column("j", DataType::LargeBinary, Some(SqlType::Json)),
            column("h", DataType::Binary, Some(SqlType::Object)),
            column("b", DataType::Binary, Some(SqlType::Percentile)),
            column("v", DataType::LargeBinary, Some(SqlType::Variant)),
            column("i", DataType::FixedSizeBinary(16), Some(SqlType::LargeInt)),
            column("raw", DataType::FixedSizeBinary(16), None),
            column(
                "ja",
                DataType::List(Arc::new(Field::new("item", DataType::LargeBinary, true))),
                Some(SqlType::Array(Box::new(SqlType::Json))),
            ),
            column(
                "ja_meta",
                DataType::List(Arc::new(
                    Field::new("source_item", DataType::LargeBinary, false).with_metadata(
                        std::collections::HashMap::<String, String>::from([(
                            "provider".to_string(),
                            "retained-source".to_string(),
                        )]),
                    ),
                )),
                Some(SqlType::Array(Box::new(SqlType::Json))),
            ),
        ];
        let planner = TableDef {
            name: table.into(),
            columns,
            iceberg_row_lineage_metadata_columns: vec![],
            source: ScanSource::Sql(SqlScanSource::new(
                SqlTableBindingId::new(
                    SqlTableBindingScopeId::new(NonZeroU64::new(811).unwrap()),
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

fn analyze(
    authors: &dyn crate::compiler::SqlFunctionCatalog,
    sql: &str,
) -> crate::analysis::ResolvedQuery {
    let query = &novarocks_sql_parser::parser::parse_query(sql).unwrap();
    super::super::analyze(authors, query, &SourceCatalog, "default")
        .unwrap()
        .0
}

#[test]
fn values_retain_temporal_assignment_domains() {
    use novarocks_scalar_types::{TemporalPrecision, TemporalType};

    let nested = analyze(
        sql_catalog![Collection, Conversion],
        "VALUES ARRAY[TIMESTAMP '2024-01-01 00:00:00.123456789012 UTC'], \
         ARRAY[TIMESTAMP '2024-01-01 08:00:00.123456789012 Asia/Shanghai']",
    );
    let item = nested.output_columns[0].value_type.child_at(0).unwrap();
    assert_eq!(
        item.value_type().temporal(),
        Some(TemporalType::TimestampWithTimeZone(
            TemporalPrecision::PICOSECONDS
        ))
    );

    let scalar = analyze(
        sql_catalog![Collection, Conversion],
        "VALUES TIMESTAMP '2024-01-01 00:00:00.123456', \
         TIMESTAMP '2024-01-01 00:00:00.123456789012'",
    );
    assert_eq!(
        scalar.output_columns[0].value_type.value_type().temporal(),
        Some(TemporalType::Timestamp(TemporalPrecision::PICOSECONDS))
    );
    let crate::analysis::QueryBody::Values(values) = scalar.body else {
        panic!("expected VALUES");
    };
    assert!(values.rows.iter().all(|row| {
        row[0]
            .value_type
            .same_value_domain(&scalar.output_columns[0].value_type)
    }));
}

#[test]
fn catalog_root_identity_survives_projection_alias_derived_cte_and_outer_padding() {
    let expected = [
        ValueLogicalType::Json,
        ValueLogicalType::Object,
        ValueLogicalType::Percentile,
        ValueLogicalType::Variant,
        ValueLogicalType::LargeInt,
        ValueLogicalType::Physical,
    ];
    for sql in [
        "SELECT j,h,b,v,i,raw FROM source",
        "SELECT q.j,q.h,q.b,q.v,q.i,q.raw FROM (SELECT j,h,b,v,i,raw FROM source) q",
        "WITH q AS (SELECT j,h,b,v,i,raw FROM source) SELECT j,h,b,v,i,raw FROM q",
        "SELECT r.j,r.h,r.b,r.v,r.i,r.raw FROM source l LEFT JOIN source r ON 1=1",
    ] {
        let resolved = analyze(sql_catalog![Value], sql);
        let QueryBody::Select(select) = &resolved.body else {
            panic!("expected select");
        };
        for ((output, project), logical) in resolved
            .output_columns
            .iter()
            .zip(&select.projection)
            .zip(expected)
        {
            assert_eq!(output.value_type.logical_type(), logical, "{sql}");
            assert_eq!(project.expr.value_type, output.value_type, "{sql}");
            if sql.contains("LEFT JOIN") {
                assert!(output.value_type.nullable());
            }
        }
    }
}

#[test]
fn actual_field_domain_reaches_concat_arguments_and_bound_result() {
    let resolved = analyze(
        sql_catalog![Collection],
        "SELECT concat(ja, CAST(ARRAY[] AS ARRAY(JSON))) FROM source",
    );
    let QueryBody::Select(select) = resolved.body else {
        panic!("expected select")
    };
    let expression = &select.projection[0].expr;
    let ExprKind::FunctionCall { args, binding, .. } = &expression.kind else {
        panic!("expected actual call")
    };
    assert_eq!(binding.function_id.as_str(), "builtin.scalar/concat/v1");
    assert_eq!(
        args[0].value_type.child_at(0).unwrap().logical_type(),
        ValueLogicalType::Json
    );
    let novarocks_functions::FunctionResultType::Scalar(result) = &binding.selected.result_type
    else {
        panic!("expected scalar")
    };
    assert_eq!(&expression.value_type, result);
    let DataType::List(item) = &result.data_type() else {
        panic!("expected list")
    };
    let expected =
        crate::test_value_types::string_list(item.is_nullable(), true, result.nullable());
    assert_eq!(result, &expected);
    assert!(item.metadata().as_arc().is_none());
}

#[test]
fn unnest_uses_complete_selected_relation_domain() {
    let resolved = analyze(
        sql_catalog![Collection],
        "SELECT u.* FROM source, UNNEST(ja) u",
    );
    assert_eq!(
        resolved.output_columns[0].value_type.logical_type(),
        ValueLogicalType::Json
    );
}

#[test]
fn ordinality_has_an_independent_anonymous_bigint_identity() {
    let resolved = analyze(
        sql_catalog![Collection],
        "SELECT u.* FROM source, UNNEST(ja, ja) WITH ORDINALITY AS u",
    );
    let columns = &resolved.output_columns;
    assert_eq!(columns.len(), 3);
    assert_eq!(columns[0].value_type.logical_type(), ValueLogicalType::Json);
    assert_eq!(columns[1].value_type.logical_type(), ValueLogicalType::Json);
    assert_eq!(columns[2].value_type.data_type(), &DataType::Int64);
    assert_ne!(columns[1].column_id, columns[2].column_id);
    assert!(columns[2].field_name.is_none());
    for (sql, expected) in [
        (
            "SELECT * FROM source, UNNEST(ja) WITH ORDINALITY AS u(x)",
            crate::analyze_error::AnalyzeErrorKind::MismatchedColumnAliases,
        ),
        (
            "SELECT * FROM source, UNNEST(ja) AS u(x,p)",
            crate::analyze_error::AnalyzeErrorKind::MismatchedColumnAliases,
        ),
        (
            "SELECT u.x FROM source CROSS JOIN UNNEST(ja) WITH ORDINALITY AS u(x, x)",
            crate::analyze_error::AnalyzeErrorKind::AmbiguousName,
        ),
        (
            "SELECT j FROM source CROSS JOIN UNNEST(ja) WITH ORDINALITY AS u(x, j)",
            crate::analyze_error::AnalyzeErrorKind::AmbiguousName,
        ),
        (
            "SELECT u.ordinality FROM source, UNNEST(ja) WITH ORDINALITY AS u",
            crate::analyze_error::AnalyzeErrorKind::UnknownColumn,
        ),
    ] {
        let query = novarocks_sql_parser::parser::parse_query(sql).unwrap();
        assert_eq!(
            super::super::analyze(sql_catalog![Collection], &query, &SourceCatalog, "default")
                .unwrap_err()
                .kind(),
            expected
        );
    }
}

#[test]
fn decimal_and_json_casts_leave_an_ordinary_fixed_carrier_physical() {
    assert_eq!(
        analyze(
            sql_catalog![Identity],
            "SELECT CAST('9223372036854775808' AS DECIMAL(38,0))"
        )
        .output_columns[0]
            .value_type
            .data_type(),
        &DataType::Decimal128(38, 0)
    );
    assert_eq!(
        analyze(sql_catalog![Identity], "SELECT raw FROM source").output_columns[0]
            .value_type
            .logical_type(),
        ValueLogicalType::Physical
    );
    assert_eq!(
        analyze(sql_catalog![Identity], "SELECT CAST(NULL AS JSON)").output_columns[0]
            .value_type
            .logical_type(),
        ValueLogicalType::Json
    );
    assert_eq!(
        analyze(sql_catalog![Identity], "SELECT CAST('not JSON' AS JSON)").output_columns[0]
            .value_type
            .logical_type(),
        ValueLogicalType::Json
    );
}

#[test]
fn typed_empty_array_uses_the_original_unknown_constructor_and_complete_json_cast() {
    for sql in [
        "SELECT CAST([] AS ARRAY<JSON>)",
        "SELECT CAST(ARRAY[] AS ARRAY(JSON))",
    ] {
        let resolved = analyze(sql_catalog![Collection], sql);
        let QueryBody::Select(select) = resolved.body else {
            panic!("expected select");
        };
        let expression = &select.projection[0].expr;
        let ExprKind::Cast {
            expr,
            target,
            cast_mode,
            ..
        } = &expression.kind
        else {
            panic!("expected ordinary outer CAST");
        };
        assert_eq!(
            *cast_mode,
            Some(novarocks_scalar_types::TrinoCastMode::Explicit)
        );
        let expected = crate::test_value_types::string_list(true, true, false);
        assert_eq!(expression.value_type, expected);
        assert_eq!(target, expected.data_type());
        assert_eq!(
            expression.value_type.try_to_field("result").unwrap(),
            expected.try_to_field("result").unwrap()
        );
        let ExprKind::FunctionCall { args, binding, .. } = &expr.kind else {
            panic!("original independent ARRAY constructor");
        };
        assert!(args.is_empty());
        assert!(binding.result_constraint().is_none());
        assert!(!expr.value_type.nullable());
        assert_eq!(
            expr.value_type.child_at(0).unwrap().data_type(),
            &DataType::Null
        );
        assert_eq!(
            expr.value_type.child_at(0).unwrap().logical_type(),
            ValueLogicalType::Physical
        );
        let novarocks_functions::FunctionResultType::Scalar(result) = &binding.selected.result_type
        else {
            panic!("array scalar result");
        };
        assert_eq!(result, &expr.value_type);
        let DataType::List(item) = expression.value_type.data_type() else {
            panic!("JSON list");
        };
        assert_eq!(item.data_type(), &DataType::LargeBinary);
        assert!(item.is_nullable());
        assert!(item.metadata().as_arc().is_none());
    }
}

struct StopAt {
    error: CompileControlError,
    at_entry: bool,
}
impl PureCompileControl for StopAt {
    fn checkpoint(&self, _: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        if self.at_entry || units == 256 {
            Err(self.error.clone())
        } else {
            Ok(())
        }
    }
}

#[test]
fn declared_source_validation_preserves_typed_control_at_entry_and_inside_fields() {
    let source = column(
        "wide",
        DataType::Struct(Fields::from(
            (0..320)
                .map(|i| Field::new(format!("f{i}"), DataType::Utf8, true))
                .collect::<Vec<_>>(),
        )),
        None,
    );
    for error in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        for at_entry in [true, false] {
            let failure = helpers::column_value_type(
                &source,
                &StopAt {
                    error: error.clone(),
                    at_entry,
                },
            )
            .unwrap_err();
            assert_eq!(failure.control_error(), Some(error.clone()));
        }
    }
    let validated =
        helpers::column_value_type(&source, crate::optimizer::test_optimizer_control()).unwrap();
    assert_eq!(validated.data_type().clone(), source.data_type);
}

#[test]
fn conflicting_catalog_tag_is_rejected_without_carrier_guess() {
    let source = column("j", DataType::FixedSizeBinary(16), Some(SqlType::Json));
    assert!(
        helpers::column_value_type(&source, crate::optimizer::test_optimizer_control()).is_err()
    );
    let source = column("plain", DataType::FixedSizeBinary(16), None);
    assert_eq!(
        helpers::column_value_type(&source, crate::optimizer::test_optimizer_control())
            .unwrap()
            .logical_type(),
        ValueLogicalType::Physical
    );
}

#[test]
fn scope_padding_preserves_source_and_parameter_domains_without_retagging_factory() {
    let factory = Rc::new(RefCell::new(ColumnRefFactory::new()));
    let mut scope = AnalyzerScope::new(factory.clone());
    let ty = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        false,
        ValueLogicalType::Json,
    )
    .unwrap();
    let id = scope.add_column(Some("t"), "j", ty.clone());
    scope.mark_all_nullable();
    assert_eq!(
        scope.resolve_value_type(Some("t"), "j").unwrap().1,
        helpers::with_nullability(ty.clone(), true)
    );
    assert_eq!(factory.borrow().value_type(id), Some(&ty));
}

#[test]
fn assignment_common_owner_preserves_complete_same_domain_and_null_sources() {
    let control = crate::optimizer::test_optimizer_control();
    for (carrier, logical) in [
        (DataType::LargeBinary, ValueLogicalType::Json),
        (DataType::Binary, ValueLogicalType::Object),
        (DataType::Binary, ValueLogicalType::Percentile),
        (DataType::LargeBinary, ValueLogicalType::Variant),
        (DataType::FixedSizeBinary(16), ValueLogicalType::LargeInt),
        (DataType::FixedSizeBinary(16), ValueLogicalType::Physical),
    ] {
        let source = FunctionValueType::try_with_logical_type(carrier, false, logical).unwrap();
        let nil = FunctionValueType::new(DataType::Null, true);
        assert_eq!(
            helpers::assignment_common_value_type(&source, &nil, control).unwrap(),
            helpers::with_nullability(source.clone(), true)
        );
        assert_eq!(
            helpers::assignment_common_value_type(&nil, &source, control).unwrap(),
            helpers::with_nullability(source.clone(), true)
        );
        assert_eq!(
            helpers::assignment_common_value_type(&source, &source, control).unwrap(),
            source
        );
    }
    let left = column(
        "nested",
        DataType::List(Arc::new(Field::new("item", DataType::LargeBinary, false))),
        Some(SqlType::Array(Box::new(SqlType::Json))),
    );
    let right = column(
        "nested",
        DataType::List(Arc::new(Field::new("item", DataType::LargeBinary, true))),
        Some(SqlType::Array(Box::new(SqlType::Json))),
    );
    let left = helpers::column_value_type(&left, control).unwrap();
    let right = helpers::column_value_type(&right, control).unwrap();
    let common = helpers::assignment_common_value_type(&left, &right, control).unwrap();
    let DataType::List(item) = &common.data_type() else {
        panic!("expected list");
    };
    assert!(item.is_nullable());
    assert_eq!(
        common,
        crate::test_value_types::string_list(true, true, false)
    );
    assert!(item.metadata().as_arc().is_none());
}

#[test]
fn case_union_and_values_use_the_same_authored_source_domains() {
    for sql in [
        "SELECT CASE WHEN TRUE THEN j ELSE NULL END FROM source",
        "SELECT j FROM source UNION ALL SELECT NULL",
        "VALUES (json_parse('{}')),(NULL)",
    ] {
        assert_eq!(
            analyze(sql_catalog![Json], sql).output_columns[0]
                .value_type
                .logical_type(),
            ValueLogicalType::Json,
            "{sql}"
        );
    }
}

#[test]
fn scalar_aggregate_and_window_outputs_are_complete_selected_owner_facts() {
    for sql in [
        "SELECT json_parse('{}')",
        "SELECT array_agg(j) FROM source",
        "SELECT first_value(j) OVER () FROM source",
    ] {
        let query = analyze(sql_catalog![Json, Window, Aggregate], sql);
        let QueryBody::Select(select) = query.body else {
            panic!("expected select");
        };
        let expression = &select.projection[0].expr;
        let binding = match &expression.kind {
            ExprKind::FunctionCall { binding, .. } | ExprKind::WindowCall { binding, .. } => {
                binding
            }
            ExprKind::AggregateCall { resolved, .. } => resolved,
            _ => panic!("expected exact bound call"),
        };
        let novarocks_functions::FunctionResultType::Scalar(result) = &binding.selected.result_type
        else {
            panic!("expected scalar");
        };
        assert_eq!(&expression.value_type, result, "{sql}");
        assert_eq!(&query.output_columns[0].value_type, result, "{sql}");
    }
}

fn projection(sql: &str) -> crate::analysis::TypedExpr {
    let QueryBody::Select(mut select) = analyze(
        sql_catalog![Numeric, Text, Collection, Value, Conversion, Json],
        sql,
    )
    .body
    else {
        panic!("expected select");
    };
    select.projection.remove(0).expr
}

#[test]
fn round_and_truncate_decimal_result_is_the_exact_selected_binding() {
    use novarocks_functions::FunctionResultType;

    for name in ["round", "truncate"] {
        for digits in [
            Some("2"),
            Some("-1"),
            Some("128"),
            Some("256"),
            Some("digits"),
            Some("CAST(NULL AS INTEGER)"),
            None,
        ] {
            let arguments = match digits {
                Some(digits) => format!("decimal_value, {digits}"),
                None => "decimal_value".to_string(),
            };
            let sql = format!(
                "SELECT {name}({arguments}) FROM \
                 (SELECT CAST(1.234 AS DECIMAL(18, 6)) AS decimal_value, 2 AS digits) source"
            );
            let expression = projection(&sql);
            let ExprKind::FunctionCall { binding, args, .. } = &expression.kind else {
                panic!("expected the actual selected decimal call: {sql}");
            };
            assert_eq!(
                args[0].value_type.data_type().clone(),
                DataType::Decimal128(18, 6)
            );
            assert_eq!(
                args[0].value_type.logical_type(),
                ValueLogicalType::Physical
            );
            if digits == Some("digits") {
                assert!(matches!(args[1].kind, ExprKind::ColumnRef { .. }));
            }
            if digits.is_some() {
                assert_eq!(args[1].value_type.data_type(), &DataType::Int32);
            }
            let (precision, scale) = match (name, digits.is_some()) {
                ("round", true) => (19, 6),
                ("round", false) => (13, 0),
                (_, true) => (18, 6),
                (_, false) => (12, 0),
            };
            let expected = FunctionValueType::new(
                DataType::Decimal128(precision, scale),
                args.iter().any(|arg| arg.value_type.nullable()),
            );
            let FunctionResultType::Scalar(selected) = &binding.selected.result_type else {
                panic!("decimal scalar selected a relation result: {sql}");
            };
            assert_eq!(selected, &expected, "independent decimal shape: {sql}");
            assert_eq!(
                &expression.value_type, selected,
                "exact result owner: {sql}"
            );
            assert_eq!(
                binding.function_id.as_str(),
                format!("builtin.scalar/{name}/v1"),
                "the real builtin must author the selected result: {sql}"
            );
        }
    }
    for sql in [
        "SELECT round(1e0, BIGINT '1')",
        "SELECT truncate(1e0, 1)",
        "SELECT dround(1e0)",
    ] {
        let query = novarocks_sql_parser::parser::parse_query(sql).unwrap();
        let error = super::super::analyze(sql_catalog![Numeric], &query, &SourceCatalog, "default")
            .unwrap_err();
        assert_eq!(
            error.kind(),
            crate::analyze_error::AnalyzeErrorKind::UnknownFunction,
            "{sql}"
        );
    }
}

/// This fixture's declared scalar preserves the source scale and ignores the
/// digits value. Its spelling does not grant the builtin ROUND result policy.
struct ScalePreservingRoundResolver;

impl ScalePreservingRoundResolver {
    const OVERLOAD: &str = "test.scalar/scale_preserving_round/0/v1";

    fn selection(
        request: novarocks_functions::FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<
        novarocks_functions::FunctionBindingSelection,
        novarocks_functions::FunctionBindingError,
    > {
        use novarocks_functions::{
            FunctionArgument, FunctionArgumentType, FunctionBindingError, FunctionBindingSelection,
            FunctionOverloadId, FunctionResultType,
        };
        let mut work = novarocks_scalar_types::CompileCheckpoints::try_new(
            control,
            CompilePhase::FunctionSpecialization,
        )?;
        let result = (|| {
            let [
                FunctionArgument::Value {
                    value_type: source, ..
                },
                FunctionArgument::Value {
                    value_type: digits, ..
                },
            ] = request.arguments
            else {
                return Err(FunctionBindingError::NoMatchingOverload);
            };
            work.step()?;
            if request.logical_argument_count != 2
                || request.expected_result_type.is_some()
                || source.logical_type() != ValueLogicalType::Physical
                || *source.data_type() != DataType::Decimal128(18, 6)
                || digits.logical_type() != ValueLogicalType::Physical
                || !matches!(
                    digits.data_type(),
                    DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
                )
            {
                return Err(FunctionBindingError::NoMatchingOverload);
            }
            work.step()?;
            Ok(FunctionBindingSelection {
                overload: FunctionOverloadId::try_new(Self::OVERLOAD).unwrap(),
                argument_types: novarocks_scalar_types::TypedFactSlice::from_pure_boxed(
                    vec![
                        FunctionArgumentType::Value(source.clone()),
                        FunctionArgumentType::Value(digits.clone()),
                    ]
                    .into_boxed_slice(),
                ),
                result_type: FunctionResultType::Scalar(FunctionValueType::new(
                    DataType::Decimal128(38, 6),
                    true,
                )),
                aggregate: None,
            })
        })();
        if result
            .as_ref()
            .err()
            .is_some_and(|error| error.control_error().is_some())
        {
            return result;
        }
        work.finish()?;
        result
    }
}

impl novarocks_functions::FunctionBindingResolver for ScalePreservingRoundResolver {
    fn resolve(
        &self,
        request: novarocks_functions::FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<
        novarocks_functions::FunctionBindingSelection,
        novarocks_functions::FunctionBindingError,
    > {
        Self::selection(request, control)
    }

    fn select_at_overload_observed(
        &self,
        overload: &novarocks_functions::FunctionOverloadId,
        request: novarocks_functions::FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<
        novarocks_functions::FunctionBindingSelection,
        novarocks_functions::FunctionBindingError,
    > {
        control.checkpoint(CompilePhase::FunctionSpecialization, 0)?;
        if overload.as_str() != Self::OVERLOAD {
            return Err(novarocks_functions::FunctionBindingError::NoMatchingOverload);
        }
        Self::selection(request, control)
    }

    fn validate_selected(
        &self,
        selected: &novarocks_functions::FunctionBindingSelection,
        request: novarocks_functions::FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<(), novarocks_functions::FunctionBindingError> {
        if selected == &Self::selection(request, control)? {
            Ok(())
        } else {
            Err(novarocks_functions::FunctionBindingError::NoMatchingOverload)
        }
    }
}

#[test]
fn same_spelling_custom_round_result_is_not_reauthored_by_analyzer() {
    use novarocks_functions::{
        EngineFunctionCatalogBuilder, FunctionBindingDeclaration, FunctionDefinition,
        FunctionFailureBehavior, FunctionId, FunctionKind, FunctionOverloadDeclaration,
        FunctionOverloadId, FunctionResultType, FunctionVisibility, FunctionVolatility,
    };
    use novarocks_scalar_types::{
        ArgumentControl, FunctionEffectDeclaration, FunctionInstanceState,
        FunctionIntrinsicRowError, FunctionNullBehavior, ObservableEffects,
    };

    let identity = FunctionId::try_new("test.scalar/scale_preserving_round/v1").unwrap();
    let declaration = FunctionBindingDeclaration::try_new_complete(
        identity.clone(),
        FunctionKind::Scalar,
        [FunctionOverloadDeclaration::from_effects(
            FunctionOverloadId::try_new(ScalePreservingRoundResolver::OVERLOAD).unwrap(),
            "Physical Decimal128(18,6), Physical signed integer",
            "Physical Decimal128(38,6), nullable; preserve the source scale",
            None,
            FunctionEffectDeclaration {
                value_stability: FunctionVolatility::Immutable,
                own_row_error: FunctionIntrinsicRowError::NoRowError,
                failure_behavior: FunctionFailureBehavior::Propagate,
                null_behavior: FunctionNullBehavior::Strict,
                argument_control: ArgumentControl::Eager,
                instance_state: FunctionInstanceState::None,
                observable_effects: ObservableEffects::NONE,
                environment_dependencies: Box::new([]),
            },
        )],
    )
    .unwrap();
    let mut builder = EngineFunctionCatalogBuilder::new();
    builder
        .register(
            FunctionDefinition::try_new_bound(
                "round",
                FunctionVisibility::Public,
                declaration,
                Arc::new(ScalePreservingRoundResolver),
            )
            .unwrap(),
        )
        .unwrap();
    let catalog = builder.seal_bound().unwrap();
    let query = &novarocks_sql_parser::parser::parse_query(
        "SELECT round(CAST(1.234 AS DECIMAL(18, 6)), 2)",
    )
    .unwrap();
    let resolved = super::super::analyze_with_function_catalog(
        query,
        &SourceCatalog,
        "default",
        &catalog,
        crate::constant::test_constant_policy(),
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap()
    .0;
    let QueryBody::Select(select) = resolved.body else {
        panic!("expected the custom round projection");
    };
    let expression = &select.projection[0].expr;
    let ExprKind::FunctionCall { binding, args, .. } = &expression.kind else {
        panic!("expected the custom selected round call");
    };
    assert_eq!(binding.function_id, identity);
    assert!(matches!(
        args[1].kind,
        ExprKind::Literal(crate::analysis::LiteralValue::Int(2))
    ));
    let FunctionResultType::Scalar(selected) = &binding.selected.result_type else {
        panic!("custom round must select a scalar");
    };
    assert_eq!(
        selected,
        &FunctionValueType::new(DataType::Decimal128(38, 6), true)
    );
    assert_eq!(&expression.value_type, selected);
}

fn explicit_cast_source(expression: &crate::analysis::TypedExpr) -> &crate::analysis::TypedExpr {
    let ExprKind::Cast {
        expr,
        target,
        cast_mode,
        ..
    } = &expression.kind
    else {
        panic!("expected an explicit SQL cast, got {:?}", expression.kind);
    };
    assert_eq!(*cast_mode, Some(TrinoCastMode::Explicit));
    assert_eq!(target, expression.value_type.data_type());
    expr
}

#[test]
fn explicit_logical_casts_keep_the_original_source_and_target_domain() {
    for (sql, original_domain, result_domain) in [
        (
            "SELECT CAST(j AS VARCHAR) FROM source",
            ValueLogicalType::Json,
            ValueLogicalType::Physical,
        ),
        (
            "SELECT CAST(j AS JSON) FROM source",
            ValueLogicalType::Json,
            ValueLogicalType::Json,
        ),
        (
            "SELECT CAST('not JSON' AS JSON)",
            ValueLogicalType::Physical,
            ValueLogicalType::Json,
        ),
        (
            "SELECT CAST(1 AS BIGINT)",
            ValueLogicalType::Physical,
            ValueLogicalType::Physical,
        ),
    ] {
        let expression = projection(sql);
        assert_eq!(
            explicit_cast_source(&expression).value_type.logical_type(),
            original_domain,
            "{sql}"
        );
        assert_eq!(expression.value_type.logical_type(), result_domain, "{sql}");
    }
}

#[test]
fn mixed_case_requires_explicit_conversion_and_arrays_keep_the_original_json_source() {
    let query = novarocks_sql_parser::parser::parse_query(
        "SELECT CASE WHEN TRUE THEN j ELSE 'text' END FROM source",
    )
    .unwrap();
    let error = super::super::analyze(sql_catalog![Collection], &query, &SourceCatalog, "default")
        .unwrap_err();
    assert_eq!(
        error.kind(),
        crate::analyze_error::AnalyzeErrorKind::TypeMismatch
    );
    for sql in [
        "SELECT CAST([j] AS ARRAY<VARCHAR>) FROM source",
        "SELECT CAST(ARRAY[j] AS ARRAY(VARCHAR)) FROM source",
    ] {
        let expression = projection(sql);
        assert_eq!(
            expression.value_type.child_at(0).unwrap().logical_type(),
            ValueLogicalType::Physical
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
        let ExprKind::FunctionCall { args, binding, .. } = &expr.kind else {
            panic!("original independent ARRAY source");
        };
        assert_eq!(
            binding.function_id.as_str(),
            "builtin.scalar/__array_literal/v1"
        );
        assert_eq!(
            expr.value_type.child_at(0).unwrap().logical_type(),
            ValueLogicalType::Json
        );
        assert_eq!(args.len(), 1);
        assert!(matches!(args[0].kind, ExprKind::ColumnRef { .. }));
        assert_eq!(args[0].value_type.logical_type(), ValueLogicalType::Json);
        assert_eq!(args[0].value_type.data_type(), &DataType::LargeBinary);
        let novarocks_functions::FunctionResultType::Scalar(result) = &binding.selected.result_type
        else {
            panic!("ARRAY scalar")
        };
        assert_eq!(result, &expr.value_type);
    }
}

#[test]
fn explicit_cast_keeps_literal_and_evaluated_null_sources() {
    let literal = projection("SELECT CAST(NULL AS JSON)");
    assert!(matches!(
        explicit_cast_source(&literal).kind,
        ExprKind::Literal(crate::analysis::LiteralValue::Null)
    ));
    assert_eq!(literal.value_type.logical_type(), ValueLogicalType::Json);
    assert!(literal.value_type.nullable());
    let expression = projection("SELECT CAST(element_at([], 1) AS JSON)");
    let source = explicit_cast_source(&expression);
    assert!(matches!(source.kind, ExprKind::FunctionCall { .. }));
    assert_eq!(source.value_type.data_type(), &DataType::Null);
    assert_eq!(expression.value_type.logical_type(), ValueLogicalType::Json);
    assert!(expression.value_type.nullable());
}

#[test]
fn hidden_conversion_cannot_be_selected_as_a_user_function() {
    let query = &novarocks_sql_parser::parser::parse_query(
        "SELECT __value_domain_conversion(j) FROM source",
    )
    .unwrap();
    assert!(
        super::super::analyze(sql_catalog![Conversion], query, &SourceCatalog, "default").is_err()
    );
}

#[derive(Debug)]
struct MissingConversionPort;
impl crate::compiler::SqlFunctionCatalog for MissingConversionPort {
    fn snapshot(&self) -> Arc<dyn crate::compiler::SqlFunctionCatalog> {
        Arc::new(Self)
    }
    fn resolve_scalar_signature(
        &self,
        name: &str,
        args: &[DataType],
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        novarocks_functions::ResolvedFunctionSignature,
        novarocks_functions::FunctionResolutionError,
    > {
        sql_catalog![Collection].resolve_scalar_signature(name, args, control)
    }
    fn contains_aggregate(&self, name: &str) -> bool {
        sql_catalog![Aggregate].contains_aggregate(name)
    }
    fn resolve_aggregate_signature(
        &self,
        name: &str,
        args: &[DataType],
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        novarocks_functions::ResolvedAggregateSignature,
        novarocks_functions::FunctionResolutionError,
    > {
        sql_catalog![Aggregate].resolve_aggregate_signature(name, args, control)
    }
    fn resolve_aggregate_trusted(
        &self,
        name: &str,
        args: &[DataType],
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        novarocks_functions::ResolvedAggregateSignature,
        novarocks_functions::FunctionResolutionError,
    > {
        sql_catalog![Aggregate].resolve_aggregate_trusted(name, args, control)
    }
    fn volatility(&self, name: &str) -> novarocks_functions::FunctionVolatility {
        sql_catalog![Collection].volatility(name)
    }
}

#[test]
fn internal_value_conversion_preserves_the_supplied_catalog_boundary() {
    let control = crate::compiler::SqlCompileControl::unbounded();
    let convert = |catalog: &dyn crate::compiler::SqlFunctionCatalog, source: &str| {
        super::super::value_conversion::convert_value_domain_with_catalog(
            catalog,
            projection(source),
            FunctionValueType::new(DataType::Utf8, false),
            novarocks_scalar_types::DecimalOverflowPolicy::ReportError,
            crate::constant::test_constant_policy(),
            &control,
        )
    };
    let builtin = sql_catalog![Conversion];
    let converted = convert(builtin, "SELECT i FROM source").unwrap();
    let ExprKind::FunctionCall { binding, args, .. } = &converted.kind else {
        panic!("expected the installed value-domain conversion");
    };
    assert_eq!(
        binding.function_id.as_str(),
        "builtin.scalar/__value_domain_conversion/v1"
    );
    assert_eq!(
        args[0].value_type.logical_type(),
        ValueLogicalType::LargeInt
    );
    assert_eq!(
        converted.value_type,
        FunctionValueType::new(DataType::Utf8, false)
    );

    let error = convert(&MissingConversionPort, "SELECT i FROM source").unwrap_err();
    assert!(error.to_string().contains("binding declaration"), "{error}");

    let error = convert(builtin, "SELECT j FROM source").unwrap_err();
    assert_eq!(error.message(), "no matching declared overload");
}

#[test]
fn scalar_text_arguments_require_explicit_json_conversion() {
    for name in ["json_parse", "length"] {
        let query =
            novarocks_sql_parser::parser::parse_query(&format!("SELECT {name}(j) FROM source"))
                .unwrap();
        let error =
            super::super::analyze(sql_catalog![Text, Json], &query, &SourceCatalog, "default")
                .unwrap_err();
        assert_eq!(
            error.kind(),
            crate::analyze_error::AnalyzeErrorKind::UnknownFunction
        );
        let expression = projection(&format!("SELECT {name}(CAST(j AS VARCHAR)) FROM source"));
        let ExprKind::FunctionCall { args, .. } = &expression.kind else {
            panic!("expected the bound scalar call");
        };
        assert_eq!(
            explicit_cast_source(&args[0]).value_type.logical_type(),
            ValueLogicalType::Json
        );
        assert_eq!(
            args[0].value_type.logical_type(),
            ValueLogicalType::Physical
        );
    }
}

#[test]
fn nested_json_conversion_preserves_source_facts_before_same_domain_cast() {
    let original = projection("SELECT ja_meta FROM source");
    assert_eq!(
        original.value_type,
        crate::test_value_types::string_list(false, true, false)
    );
    // Connector layout facts are independent of the canonical analyzed value.
    let source = SourceCatalog
        .resolve_table_for_analysis(None, "default", "source")
        .unwrap();
    let declared = source
        .catalog
        .columns
        .iter()
        .find(|column| column.name == "ja_meta")
        .unwrap();
    let DataType::List(connector_item) = &declared.data_type else {
        panic!("provider source list");
    };
    assert_eq!(connector_item.name(), "source_item");
    assert!(!connector_item.is_nullable());
    assert_eq!(
        connector_item
            .metadata()
            .get("provider")
            .map(String::as_str),
        Some("retained-source")
    );
    for (cast, mode) in [
        ("CAST", novarocks_scalar_types::TrinoCastMode::Explicit),
        ("TRY_CAST", novarocks_scalar_types::TrinoCastMode::Try),
    ] {
        let expression = projection(&format!(
            "WITH SESSION sql_mode = 'ERROR_IF_OVERFLOW' SELECT {cast}(ja_meta AS ARRAY<VARCHAR>) FROM source"
        ));
        let ExprKind::Cast {
            expr,
            decimal_overflow_policy,
            cast_mode,
            ..
        } = &expression.kind
        else {
            panic!("expected explicit array conversion owner");
        };
        assert_eq!(*cast_mode, Some(mode));
        assert_eq!(
            *decimal_overflow_policy,
            novarocks_scalar_types::DecimalOverflowPolicy::ReportError
        );
        // The array owner borrows the original JSON source, without a scalar
        // byte conversion or a same-carrier domain retag in front of it.
        assert_eq!(expr.value_type, original.value_type);
        assert!(matches!(&expr.kind, ExprKind::ColumnRef { column, .. } if column == "ja_meta"));
        let DataType::List(source_item) = expr.value_type.data_type() else {
            panic!("original list");
        };
        assert_eq!(source_item.name(), "item");
        assert!(!source_item.is_nullable());
        assert!(source_item.metadata().as_arc().is_none());
        assert_eq!(
            expr.value_type
                .value_type()
                .child_type_at(0)
                .unwrap()
                .domain(),
            Some(ValueLogicalType::Json)
        );
        assert_eq!(
            expression.value_type,
            FunctionValueType::new(
                DataType::List(Arc::new(Field::new("item", DataType::Utf8View, true))),
                mode == TrinoCastMode::Try,
            )
        );
        let DataType::List(target) = expression.value_type.data_type() else {
            panic!("target list");
        };
        assert_eq!(target.name(), "item");
        assert!(target.is_nullable());
        assert!(target.metadata().as_arc().is_none());
    }
}

fn control_binding_arguments(count: usize) -> Vec<crate::analysis::TypedExpr> {
    (0..count)
        .map(|index| crate::analysis::TypedExpr {
            kind: ExprKind::Literal(crate::analysis::LiteralValue::Int(index as i64)),
            value_type: FunctionValueType::new(DataType::Int64, false),
        })
        .collect()
}

#[test]
fn function_binding_adapters_preserve_control_at_entry_and_inside_actual_arguments() {
    let catalog = sql_catalog![Value];
    let arguments = control_binding_arguments(320);
    for error in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        for at_entry in [true, false] {
            let control = StopAt {
                error: error.clone(),
                at_entry,
            };
            let failure = crate::analysis::select_scalar_function(
                catalog,
                "coalesce",
                &arguments,
                crate::constant::test_constant_policy(),
                &control,
            )
            .unwrap_err();
            assert!(
                matches!(failure, novarocks_functions::FunctionBindingError::Control(actual) if actual == error)
            );
            let failure = match super::super::resolve_expr::bind_scalar_function_call_with_catalog(
                catalog,
                "coalesce",
                arguments.clone(),
                novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
                crate::constant::test_constant_policy(),
                &control,
            ) {
                Ok(_) => panic!("stopped argument binding must fail"),
                Err(failure) => failure,
            };
            assert_eq!(failure.control_error(), Some(error.clone()));
            assert_eq!(
                failure
                    .at_type_mismatch(novarocks_sql_parser::Span::new(3, 9))
                    .control_error(),
                Some(error.clone())
            );
        }
    }
    let binding = crate::analysis::select_scalar_function(
        catalog,
        "coalesce",
        &arguments,
        crate::constant::test_constant_policy(),
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap();
    assert_eq!(binding.selected.argument_types.len(), 320);
    let novarocks_functions::FunctionResultType::Scalar(result) = &binding.selected.result_type
    else {
        panic!("coalesce must have a scalar result");
    };
    assert_eq!(result.data_type().clone(), DataType::Int64);
    assert_eq!(result.logical_type(), ValueLogicalType::Physical);
}

#[test]
fn scalar_selection_preserves_request_control_even_for_unmatched_calls() {
    use novarocks_functions::{FunctionArgument, FunctionBindingError};
    let catalog = sql_catalog![Identity];
    let arguments = [FunctionArgument::Value {
        value_type: FunctionValueType::new(DataType::Int64, false),
        constant: None,
    }];
    for error in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        for name in ["unregistered_control_probe", "map_keys"] {
            let failure = catalog
                .resolve_scalar_binding(
                    name,
                    &arguments,
                    &StopAt {
                        error: error.clone(),
                        at_entry: true,
                    },
                )
                .unwrap_err();
            assert_eq!(failure.control_error(), Some(error.clone()));
        }
    }
    assert_eq!(
        catalog
            .resolve_scalar_binding(
                "unregistered_control_probe",
                &arguments,
                &crate::compiler::SqlCompileControl::unbounded(),
            )
            .unwrap_err(),
        FunctionBindingError::UnknownFunction,
    );
}

#[test]
fn aggregate_and_value_conversion_adapters_preserve_binding_control() {
    let catalog = sql_catalog![Identity];
    let source = crate::analysis::TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: crate::column_id::ColumnId::UNSET,
            qualifier: None,
            column: "json_source".into(),
        },
        value_type: FunctionValueType::try_with_logical_type(
            DataType::LargeBinary,
            true,
            ValueLogicalType::Json,
        )
        .unwrap(),
    };
    for error in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        let control = StopAt {
            error: error.clone(),
            at_entry: true,
        };
        let failure = super::super::resolve_expr::resolve_aggregate_function_call(
            catalog,
            "sum",
            &control_binding_arguments(1),
            novarocks_sql_parser::Span::new(2, 8),
            novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
            crate::constant::test_constant_policy(),
            &control,
        )
        .unwrap_err();
        assert_eq!(failure.control_error(), Some(error.clone()));
        let failure = super::super::value_conversion::convert_value_domain_with_catalog(
            catalog,
            source.clone(),
            FunctionValueType::new(DataType::Utf8, true),
            novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
            crate::constant::test_constant_policy(),
            &control,
        )
        .unwrap_err();
        assert_eq!(failure.control_error(), Some(error));
    }
}

#[test]
fn explicit_cast_preserves_the_original_json_source_across_legacy_sql_modes() {
    for settings in [
        "WITH SESSION sql_mode='ERROR_IF_OVERFLOW'",
        "WITH SESSION sql_mode=32",
    ] {
        let sql = format!(
            "{settings} SELECT CAST(q.j AS VARCHAR) AS x FROM (SELECT j,CAST(j AS VARCHAR) AS y FROM source) q"
        );
        let query = analyze(sql_catalog![Identity], &sql);
        let QueryBody::Select(select) = &query.body else {
            panic!("select");
        };
        let outer = &select.projection[0].expr;
        let Some(crate::analysis::Relation::Subquery { query: inner, .. }) = &select.from else {
            panic!("derived query");
        };
        let QueryBody::Select(inner) = &inner.body else {
            panic!("inner select");
        };
        let inner = &inner.projection[1].expr;
        assert_eq!(
            explicit_cast_source(outer).value_type,
            explicit_cast_source(inner).value_type
        );
        assert_eq!(
            explicit_cast_source(outer).value_type.logical_type(),
            ValueLogicalType::Json
        );
        assert_eq!(outer.value_type, inner.value_type);
        assert_eq!(outer.value_type.logical_type(), ValueLogicalType::Physical);
    }
}

#[test]
fn variant_subscript_preserves_json_union_operand_and_exact_cast_result() {
    use novarocks_functions::FunctionArgumentType;

    for sql in [
        r#"SELECT CAST(CAST(json_parse('{"a":1}') AS VARIANT)['a'] AS BIGINT)"#,
        r#"WITH source_values AS (
            SELECT 1 AS id, json_parse('{"a":1,"b":"x"}') AS v
            UNION ALL SELECT 2, json_parse('{"a":99,"b":"y"}')
            UNION ALL SELECT 3, json_parse('{"b":"no-a"}')
            UNION ALL SELECT 4, json_parse('{"a":1.5}')
            UNION ALL SELECT 5, NULL
            UNION ALL SELECT 6, json_parse('{"a":"abc"}')
        ) SELECT id, CAST(CAST(v AS VARIANT)['a'] AS BIGINT) FROM source_values ORDER BY id"#,
    ] {
        let query = analyze(sql_catalog![Value, Json], sql);
        let QueryBody::Select(select) = &query.body else {
            panic!("original outer SELECT");
        };
        let result = &select.projection.last().unwrap().expr;
        let subscript = explicit_cast_source(result);
        let ExprKind::FunctionCall { args, binding, .. } = &subscript.kind else {
            panic!("bound Variant subscript");
        };
        assert_eq!(
            binding.function_id,
            novarocks_scalar_types::OperatorFunction::VariantSubscript.function_id()
        );
        assert_eq!(
            binding.selected.argument_types[0],
            FunctionArgumentType::Value(args[0].value_type.clone())
        );
        assert_eq!(
            subscript.value_type.logical_type(),
            ValueLogicalType::Variant
        );
        assert!(subscript.value_type.nullable());
        let json = explicit_cast_source(&args[0]);
        assert_eq!(json.value_type.data_type(), &DataType::LargeBinary);
        assert_eq!(json.value_type.logical_type(), ValueLogicalType::Json);
        assert_eq!(result.value_type.data_type(), &DataType::Int64);
        assert_eq!(result.value_type.logical_type(), ValueLogicalType::Physical);
        assert!(result.value_type.nullable());
    }
}
