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

use std::num::{NonZeroU32, NonZeroU64};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};

use arrow::datatypes::{DataType, Field};
use novarocks_catalog_types::schema::{ColumnDef, SqlType};
use novarocks_functions::{
    FunctionArgument, FunctionArgumentType, FunctionBindingError, FunctionResolutionError,
    FunctionResultType, FunctionVolatility, ResolvedAggregateSignature, ResolvedFunctionBinding,
    ResolvedFunctionSignature,
};
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, DecimalOverflowPolicy, FunctionKind, FunctionValueType,
    PureCompileControl, ValueLogicalType,
};

use crate::analysis::{
    ExprKind, QueryBody, ResolvedQuery, TypedExpr, WindowBound, WindowFrameType,
};
use crate::analyze_error::{AnalyzeError, AnalyzeErrorKind};
use crate::catalog::PlannerTableProvider;
use crate::compiler::SqlFunctionCatalog;

struct SourceCatalog {
    offset_nullable: bool,
}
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
        let column = |name: &str, data_type, nullable, logical_type| ColumnDef {
            name: name.into(),
            data_type,
            nullable,
            logical_type,
            write_default: None,
        };
        let nested = DataType::LargeList(Arc::new(
            Field::new("actual_item", DataType::Utf8, false).with_metadata(
                std::collections::HashMap::<String, String>::from([(
                    "provider".into(),
                    "original".into(),
                )]),
            ),
        ));
        let mut columns = vec![
            column("v", DataType::Int64, false, None),
            column("off", DataType::Int32, self.offset_nullable, None),
            column("off16", DataType::Int16, false, None),
            column("off64", DataType::Int64, self.offset_nullable, None),
            column("d", DataType::Int32, true, None),
            column("text", DataType::Utf8, true, None),
            column("j", DataType::LargeBinary, true, Some(SqlType::Json)),
            column("nested", nested, true, None),
        ];
        if table == "wide_source" {
            let fields = (0..320)
                .map(|ordinal| {
                    Field::new(
                        format!("authored_{ordinal}"),
                        DataType::Int64,
                        ordinal % 2 == 0,
                    )
                    .with_metadata(
                        std::collections::HashMap::<String, String>::from([(
                            "provider".into(),
                            format!("source-{ordinal}"),
                        )]),
                    )
                })
                .collect::<Vec<_>>();
            columns.push(column("wide", DataType::Struct(fields.into()), true, None));
        }
        let planner = TableDef {
            name: table.into(),
            columns,
            iceberg_row_lineage_metadata_columns: vec![],
            source: ScanSource::Sql(SqlScanSource::new(
                SqlTableBindingId::new(
                    SqlTableBindingScopeId::new(NonZeroU64::new(829).unwrap()),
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
    sql: &str,
    source: &SourceCatalog,
    functions: &dyn SqlFunctionCatalog,
) -> Result<ResolvedQuery, AnalyzeError> {
    let query = &novarocks_sql_parser::parser::parse_query(sql).unwrap();
    super::super::analyze_with_function_catalog_and_sql_semantics(
        query,
        source,
        "default",
        functions,
        &crate::sql_mode::SqlSemanticSettings::default(),
        crate::constant::test_constant_policy(),
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .map(|result| result.0)
}
fn projection(query: &ResolvedQuery, index: usize) -> &TypedExpr {
    let QueryBody::Select(select) = &query.body else {
        panic!("select");
    };
    &select.projection[index].expr
}
fn args(expr: &TypedExpr) -> &[TypedExpr] {
    let ExprKind::WindowCall {
        args,
        binding,
        aggregate_binding,
        ..
    } = &expr.kind
    else {
        panic!("actual selected window");
    };
    assert!(aggregate_binding.is_none());
    assert_eq!(binding.kind, FunctionKind::Window);
    assert_eq!(args.len(), binding.selected.argument_types.len());
    for (arg, selected) in args.iter().zip(binding.selected.argument_types.iter()) {
        assert_eq!(
            selected,
            &FunctionArgumentType::Value(arg.value_type.clone())
        );
    }
    assert_eq!(
        binding.selected.result_type,
        FunctionResultType::Scalar(expr.value_type.clone())
    );
    args
}
fn source_column(expr: &TypedExpr) -> (&crate::column_id::ColumnId, &str) {
    let ExprKind::ColumnRef {
        column_id, column, ..
    } = &expr.kind
    else {
        panic!("source column");
    };
    (column_id, column)
}

#[test]
fn nth_value_uses_the_original_order_and_the_current_rows_offset() {
    let query = analyze(
        "SELECT nth_value(j,off) IGNORE NULLS OVER (ORDER BY v DESC NULLS FIRST ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING), \
         nth_value(v,NULL) RESPECT NULLS OVER (), nth_value(v,1) OVER (), off FROM source",
        &SourceCatalog { offset_nullable: true },
        sql_catalog![Window, Conversion],
    ).unwrap();
    let expr = projection(&query, 0);
    let ExprKind::WindowCall {
        binding,
        order_by,
        window_frame,
        ignore_nulls,
        ..
    } = &expr.kind
    else {
        panic!("expected nth_value")
    };
    assert_eq!(binding.function_id.as_str(), "builtin.window/nth_value/v1");
    assert!(*ignore_nulls);
    assert!(!order_by[0].asc && order_by[0].nulls_first);
    let frame = window_frame.as_ref().unwrap();
    assert_eq!(
        frame.start.shape(),
        novarocks_scalar_types::WindowBound::CurrentRow
    );
    assert_eq!(
        frame.end.shape(),
        novarocks_scalar_types::WindowBound::UnboundedFollowing
    );
    assert_eq!(expr.value_type.logical_type(), ValueLogicalType::Json);
    assert!(expr.value_type.nullable());
    let offset = &args(expr)[1];
    assert_eq!(
        offset.value_type,
        FunctionValueType::new(DataType::Int64, true)
    );
    let ExprKind::Cast { expr: input, .. } = &offset.kind else {
        panic!("expected implicit widening of the source offset")
    };
    assert_eq!(source_column(input), source_column(projection(&query, 3)));
    for index in [1, 2] {
        let expr = projection(&query, index);
        assert!(matches!(
            expr.kind,
            ExprKind::WindowCall {
                ignore_nulls: false,
                ..
            }
        ));
        assert_eq!(args(expr)[1].value_type.data_type(), &DataType::Int64);
        assert_eq!(
            expr.value_type,
            FunctionValueType::new(DataType::Int64, true)
        );
    }
}

#[test]
fn nth_value_requires_over_only_for_a_matching_signature() {
    let source = SourceCatalog {
        offset_nullable: true,
    };
    for (call, kind) in [
        ("nth_value(v, off)", AnalyzeErrorKind::MissingOver),
        ("row_number()", AnalyzeErrorKind::MissingOver),
        ("nth_value(v)", AnalyzeErrorKind::UnknownFunction),
        ("nth_value(v) OVER ()", AnalyzeErrorKind::UnknownFunction),
        ("nth_value(v, text)", AnalyzeErrorKind::UnknownFunction),
        (
            "nth_value(v, text) OVER ()",
            AnalyzeErrorKind::UnknownFunction,
        ),
        (
            "nth_value(v,1,2) OVER ()",
            AnalyzeErrorKind::UnknownFunction,
        ),
        ("nth_value(v,missing)", AnalyzeErrorKind::UnknownColumn),
    ] {
        let sql = format!("SELECT {call} FROM source");
        let error = analyze(&sql, &source, sql_catalog![Window]).unwrap_err();
        assert_eq!(error.kind(), kind, "{sql}: {error}");
        assert!(error.span().is_some());
    }
}

#[test]
fn window_canonical_lead_lag_offsets_preserve_original_sources_and_policy() {
    for nullable in [false, true] {
        for mode in ["32", "ERROR_IF_OVERFLOW"] {
            let sql = format!(
                "WITH SESSION sql_mode='{mode}' SELECT lead(v,off64) OVER (PARTITION BY text ORDER BY v), lag(v,off64) OVER (ORDER BY v), off64, off64 FROM source"
            );
            let query = analyze(
                &sql,
                &SourceCatalog {
                    offset_nullable: nullable,
                },
                sql_catalog![Window],
            )
            .unwrap();
            for (index, name) in [(0, "lead"), (1, "lag")] {
                let expr = projection(&query, index);
                let ExprKind::WindowCall {
                    name: actual,
                    binding,
                    partition_by,
                    order_by,
                    ..
                } = &expr.kind
                else {
                    panic!("window");
                };
                assert_eq!(actual, name);
                assert_eq!(
                    binding.function_id.as_str(),
                    format!("builtin.window/{name}/v1")
                );
                let policy = if mode == "32" {
                    DecimalOverflowPolicy::OutputNull
                } else {
                    DecimalOverflowPolicy::ReportError
                };
                assert_eq!(binding.decimal_overflow_policy(), policy);
                let args = args(expr);
                assert_eq!(
                    args[0].value_type,
                    FunctionValueType::new(DataType::Int64, false)
                );
                assert_eq!(
                    args[1].value_type,
                    FunctionValueType::new(DataType::Int64, nullable)
                );
                // The built-in binder admits exact I64 offsets; no widening
                // capability is inferred from the helper's coercion stage.
                assert!(matches!(args[1].kind, ExprKind::ColumnRef { .. }));
                assert_eq!(
                    source_column(&args[1]),
                    source_column(projection(&query, index + 2))
                );
                assert_eq!(partition_by.len(), usize::from(index == 0));
                assert_eq!(order_by.len(), 1);
                assert_eq!(
                    expr.value_type,
                    FunctionValueType::new(DataType::Int64, true)
                );
                assert_eq!(query.output_columns[index].value_type, expr.value_type);
            }
        }
    }
}

#[test]
fn window_canonical_default_parameter_keeps_common_domain_and_original_refusal() {
    let source = SourceCatalog {
        offset_nullable: false,
    };
    let functions = sql_catalog![Window];
    let query = analyze("SELECT lead(v,off64,d) OVER (ORDER BY v), lag(v,off64,NULL) OVER (ORDER BY v), lag(v,off64,CAST(NULL AS BIGINT)) OVER (ORDER BY v), d FROM source", &source, functions).unwrap();
    let default = &args(projection(&query, 0))[2];
    assert_eq!(
        default.value_type,
        FunctionValueType::new(DataType::Int64, true)
    );
    let ExprKind::Cast { expr, .. } = &default.kind else {
        panic!("INTEGER default must be widened to BIGINT");
    };
    assert_eq!(source_column(expr), source_column(projection(&query, 3)));
    for index in [1, 2] {
        let default = &args(projection(&query, index))[2];
        assert_eq!(
            default.value_type,
            FunctionValueType::new(DataType::Int64, true)
        );
    }
    let error = analyze(
        "SELECT lead(text,off64,v) OVER (ORDER BY v) FROM source",
        &source,
        functions,
    )
    .unwrap_err();
    assert_eq!(error.kind(), AnalyzeErrorKind::UnknownFunction);
    assert!(error.span().is_some());
    assert_eq!(error.control_error(), None);
}

#[test]
fn window_canonical_arithmetic_default_retains_the_selected_shape_and_refusals() {
    use novarocks_scalar_types::OperatorFunction;

    let source = SourceCatalog {
        offset_nullable: false,
    };
    let functions = sql_catalog![Numeric, Window];
    let query = analyze(
        "SELECT lag(d, 5, 1+2+3) OVER (ORDER BY v) FROM source",
        &source,
        functions,
    )
    .unwrap();
    let default = &args(projection(&query, 0))[2];
    assert_eq!(
        default.value_type,
        FunctionValueType::new(DataType::Int32, false)
    );
    let (outer, [left, _]) =
        crate::common::binary_operator::typed_operands(default).expect("outer default addition");
    assert_eq!(outer, OperatorFunction::Add);
    let (inner, _) =
        crate::common::binary_operator::typed_operands(left).expect("inner default addition");
    assert_eq!(inner, OperatorFunction::Add);

    for sql in [
        "SELECT lag(d, 5, abs(1)+2) OVER (ORDER BY v) FROM source",
        "SELECT lag(d, 5, d+1) OVER (ORDER BY v) FROM source",
        "SELECT lag(CAST(v AS REAL), 5, 1+2+3) OVER (ORDER BY v) FROM source",
    ] {
        analyze(sql, &source, functions).unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
    let error = analyze(
        "SELECT lag(d, 5, abs(1)) OVER (ORDER BY missing) FROM source",
        &source,
        functions,
    )
    .unwrap_err();
    assert_eq!(error.kind(), AnalyzeErrorKind::UnknownColumn);
}

#[test]
fn window_frame_checks_precede_argument_resolution_and_preserve_bound_direction() {
    use AnalyzeErrorKind::*;
    let source = SourceCatalog {
        offset_nullable: false,
    };
    let functions = sql_catalog![Window, Numeric, Conversion];
    for (spec, expected) in [
        ("ROWS 0 FOLLOWING", InvalidWindowFrame),
        (
            "ROWS BETWEEN CURRENT ROW AND 0 PRECEDING",
            InvalidWindowFrame,
        ),
        (
            "ROWS BETWEEN UNBOUNDED FOLLOWING AND UNBOUNDED FOLLOWING",
            InvalidWindowFrame,
        ),
        ("GROUPS 1 PRECEDING", MissingOrderBy),
        ("RANGE 1 PRECEDING", MissingOrderBy),
        ("ORDER BY v,off RANGE 1 PRECEDING", InvalidOrderBy),
        ("ORDER BY v GROUPS 1.5 PRECEDING", TypeMismatch),
        ("ROWS NULL PRECEDING", TypeMismatch),
        ("ORDER BY CAST(v AS NUMBER) RANGE 1 PRECEDING", TypeMismatch),
    ] {
        let sql = format!("SELECT nth_value(missing_argument) OVER ({spec}) FROM source");
        let error = analyze(&sql, &source, functions).unwrap_err();
        assert_eq!(error.kind(), expected, "{sql} {error}");
    }
    for spec in [
        "GROUPS CURRENT ROW EXCLUDE TIES",
        "ORDER BY v,off RANGE CURRENT ROW EXCLUDE GROUP",
        "ORDER BY off ROWS BETWEEN 1 PRECEDING AND 2 PRECEDING EXCLUDE CURRENT ROW",
        "ORDER BY v GROUPS BETWEEN 0 FOLLOWING AND 1 FOLLOWING EXCLUDE NO OTHERS",
    ] {
        let sql = format!("SELECT nth_value(v,1) OVER ({spec}) FROM source");
        analyze(&sql, &source, functions).unwrap_or_else(|e| panic!("{sql} {e}"));
    }
}

#[test]
fn frame_bounds_preserve_typed_inputs_for_checked_runtime_evaluation() {
    let source = SourceCatalog {
        offset_nullable: false,
    };
    let functions = sql_catalog![Window, Numeric, Conversion];
    for (bound, preceding) in [
        ("-9223372036854775808 PRECEDING", true),
        (
            "-9223372036854775808 + 9223372036854775807 + 2 FOLLOWING",
            false,
        ),
        ("1 / 0 PRECEDING", true),
        ("CAST(1 AS BIGINT) FOLLOWING", false),
        ("off PRECEDING", true),
    ] {
        let sql = format!(
            "SELECT first_value(v) OVER (ORDER BY v ROWS BETWEEN {bound} AND 3 FOLLOWING) FROM source"
        );
        let query = analyze(&sql, &source, functions).unwrap_or_else(|e| panic!("{sql} {e}"));
        let ExprKind::WindowCall {
            window_frame: Some(frame),
            ..
        } = &projection(&query, 0).kind
        else {
            panic!("expected window")
        };
        assert_eq!(matches!(frame.start, WindowBound::Preceding(_)), preceding);
        assert!(matches!(frame.end, WindowBound::Following(_)));
        assert_eq!(frame.inputs().count(), 2);
        for root in frame.inputs() {
            assert!(
                matches!(&root.kind,ExprKind::FunctionCall{binding,..} if binding.function_id.as_str()=="builtin.scalar/window_frame_distance/v1")
            );
        }
    }
}

#[test]
fn window_first_last_preserve_the_original_order_frame_and_selected_result() {
    let query = analyze("SELECT first_value(j) IGNORE NULLS OVER (ORDER BY v ASC NULLS LAST ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING), last_value(nested) OVER (ORDER BY v DESC NULLS FIRST ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING), nested FROM source",
        &SourceCatalog { offset_nullable: false }, sql_catalog![Conversion, Window]).unwrap();
    for (index, expected_name, expected_asc, expected_nulls) in [
        (0, "first_value", true, false),
        (1, "last_value", false, true),
    ] {
        let expr = projection(&query, index);
        let ExprKind::WindowCall {
            name,
            binding,
            order_by,
            window_frame,
            ignore_nulls,
            ..
        } = &expr.kind
        else {
            panic!("window");
        };
        assert_eq!(name, expected_name);
        assert_eq!(
            binding.function_id.as_str(),
            format!("builtin.window/{expected_name}/v1")
        );
        assert_eq!(*ignore_nulls, index == 0);
        assert_eq!(order_by.len(), 1);
        assert_eq!(order_by[0].asc, expected_asc);
        assert_eq!(order_by[0].nulls_first, expected_nulls);
        let frame = window_frame.as_ref().unwrap();
        assert_eq!(frame.frame_type, WindowFrameType::Rows);
        assert_eq!(
            frame.start.shape(),
            novarocks_scalar_types::WindowBound::CurrentRow
        );
        assert_eq!(
            frame.end.shape(),
            novarocks_scalar_types::WindowBound::UnboundedFollowing
        );
        let child = &args(expr)[0];
        if index == 0 {
            assert!(matches!(child.kind, ExprKind::ColumnRef { .. }));
        } else {
            let ExprKind::FunctionCall { binding, args, .. } = &child.kind else {
                panic!("expected array layout conversion");
            };
            assert_eq!(
                binding.selected.overload,
                novarocks_functions::authoring::ExactPattern::Conversion(
                    novarocks_functions::value_conversion::Conversion::ArrayCommon
                )
                .identity()
                .unwrap()
            );
            assert_eq!(args.len(), 1);
            assert_eq!(
                source_column(&args[0]),
                source_column(projection(&query, 2))
            );
            assert_eq!(args[0].value_type, projection(&query, 2).value_type);
        }
        assert_eq!(child.value_type, expr.value_type);
        assert_eq!(query.output_columns[index].value_type, expr.value_type);
    }
    assert_eq!(
        projection(&query, 0).value_type.logical_type(),
        ValueLogicalType::Json
    );
    let DataType::LargeList(original) = projection(&query, 2).value_type.data_type() else {
        panic!("source LargeList");
    };
    assert_eq!(original.data_type(), &DataType::Utf8);
    let DataType::LargeList(item) = projection(&query, 1).value_type.data_type() else {
        panic!("selected LargeList");
    };
    assert_eq!(item.data_type(), &DataType::Utf8View);
    assert_eq!(item.name(), "item");
    assert!(!item.is_nullable());
    assert!(item.metadata().as_arc().is_none());
}

#[derive(Default)]
struct Trace {
    calls: Mutex<Vec<(CompilePhase, u32)>>,
    refusal: Option<(usize, CompileControlError)>,
}
impl Trace {
    fn recorded(&self) -> Vec<(CompilePhase, u32)> {
        self.calls.lock().unwrap().clone()
    }
}
impl PureCompileControl for Trace {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        let mut calls = self.calls.lock().unwrap();
        let at = calls.len();
        calls.push((phase, units));
        if let Some((index, cause)) = self.refusal.clone()
            && at == index
        {
            return Err(cause);
        }
        Ok(())
    }
}
fn bind(
    functions: &dyn SqlFunctionCatalog,
    name: &str,
    arguments: Vec<TypedExpr>,
    control: &dyn PureCompileControl,
) -> Result<(Vec<TypedExpr>, crate::binding::SqlFunctionBinding), AnalyzeError> {
    super::super::resolve_expr::bind_window_function_call_with_catalog(
        functions,
        name,
        arguments,
        novarocks_sql_parser::Span::new(7, 31),
        DecimalOverflowPolicy::ReportError,
        crate::constant::test_constant_policy(),
        control,
    )
}

#[test]
fn window_canonical_sole_helper_keeps_success_and_ordinary_control_prefixes() {
    // The whole analyzer's control is concrete. Exercise its same production
    // window helper with real analyzer-authored source expressions instead.
    let query = analyze(
        "SELECT v,NULL,d FROM source",
        &SourceCatalog {
            offset_nullable: true,
        },
        sql_catalog![Window],
    )
    .unwrap();
    for (name, count, succeeds) in [("lead", 2, true), ("lag", 3, true), ("lead", 0, false)] {
        let arguments = (0..count)
            .map(|index| projection(&query, index).clone())
            .collect::<Vec<_>>();
        let control = Trace::default();
        let result = bind(sql_catalog![Window], name, arguments.clone(), &control);
        assert_eq!(result.is_ok(), succeeds);
        if let Ok((actual, binding)) = result {
            assert_eq!(
                actual[1].value_type,
                FunctionValueType::new(DataType::Int64, true)
            );
            // typed_null_conversion preserves genuine NULL syntax while
            // authoring the selected exact I64(true) type; it is not a Cast.
            assert!(matches!(
                actual[1].kind,
                ExprKind::Literal(crate::analysis::LiteralValue::Null)
            ));
            assert_eq!(
                projection(&query, 1).value_type,
                FunctionValueType::new(DataType::Null, true)
            );
            assert_eq!(binding.kind, FunctionKind::Window);
            assert_eq!(
                binding.decimal_overflow_policy(),
                DecimalOverflowPolicy::ReportError
            );
            if count == 3 {
                assert_eq!(
                    actual[2].value_type,
                    FunctionValueType::new(DataType::Int64, true)
                );
                let ExprKind::Cast { expr: original, .. } = &actual[2].kind else {
                    panic!("the window owner selects BIGINT for the original INTEGER default");
                };
                assert_eq!(
                    original.value_type,
                    FunctionValueType::new(DataType::Int32, true)
                );
                assert_eq!(
                    source_column(original),
                    source_column(projection(&query, 2))
                );
            }
        } else {
            let error = result.unwrap_err();
            assert_eq!(error.kind(), AnalyzeErrorKind::UnknownFunction);
            assert_eq!(error.span(), Some(novarocks_sql_parser::Span::new(7, 31)));
            assert!(
                error
                    .message()
                    .starts_with("cannot bind window function `lead`")
            );
            assert_eq!(error.control_error(), None);
        }
        let trace = control.recorded();
        assert!(trace.len() >= 2);
        assert_eq!(
            trace.last().unwrap().0,
            CompilePhase::FunctionSpecialization
        );
        for at in 0..trace.len() {
            for cause in [
                CompileControlError::Cancelled,
                CompileControlError::DeadlineExceeded,
                CompileControlError::ResourceExhausted,
            ] {
                let control = Trace {
                    refusal: Some((at, cause.clone())),
                    ..Trace::default()
                };
                let error =
                    bind(sql_catalog![Window], name, arguments.clone(), &control).unwrap_err();
                assert_eq!(error.control_error(), Some(cause));
                assert_eq!(error.span(), None);
                assert_eq!(control.recorded(), trace[..=at]);
            }
        }
    }
}

#[derive(Clone, Debug)]
enum WindowFault {
    Control(usize, CompileControlError),
    StaleRebound,
    ReboundArgument,
    ReboundArity,
}
#[derive(Clone, Debug)]
struct FaultCatalog {
    fault: WindowFault,
    windows: Arc<AtomicUsize>,
}
impl FaultCatalog {
    fn new(fault: WindowFault) -> Self {
        Self {
            fault,
            windows: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn check_window_binding(&self) -> Result<usize, FunctionBindingError> {
        let at = self.windows.fetch_add(1, Ordering::SeqCst);
        if let WindowFault::Control(index, cause) = self.fault.clone()
            && at == index
        {
            return Err(FunctionBindingError::Control(cause));
        }
        Ok(at)
    }
}
impl SqlFunctionCatalog for FaultCatalog {
    fn snapshot(&self) -> Arc<dyn SqlFunctionCatalog> {
        Arc::new(self.clone())
    }
    fn resolve_scalar_signature(
        &self,
        name: &str,
        args: &[DataType],
        control: &dyn PureCompileControl,
    ) -> Result<ResolvedFunctionSignature, FunctionResolutionError> {
        sql_catalog![Numeric, Value].resolve_scalar_signature(name, args, control)
    }
    fn resolve_scalar_binding(
        &self,
        name: &str,
        args: &[FunctionArgument],
        control: &dyn PureCompileControl,
    ) -> Result<ResolvedFunctionBinding, FunctionBindingError> {
        sql_catalog![Numeric, Value].resolve_scalar_binding(name, args, control)
    }
    fn resolve_value_conversion_binding(
        &self,
        arg: &FunctionArgument,
        target: &FunctionValueType,
        control: &dyn PureCompileControl,
    ) -> Result<ResolvedFunctionBinding, FunctionBindingError> {
        sql_catalog![Numeric, Value].resolve_value_conversion_binding(arg, target, control)
    }
    fn resolve_window_binding(
        &self,
        name: &str,
        args: &[FunctionArgument],
        control: &dyn PureCompileControl,
    ) -> Result<ResolvedFunctionBinding, FunctionBindingError> {
        let at = self.check_window_binding()?;
        assert_eq!(at, 0, "called the window name resolver after selection");
        sql_catalog![Window].resolve_window_binding(name, args, control)
    }
    fn finish_window_binding(
        &self,
        original: &ResolvedFunctionBinding,
        args: &[FunctionArgument],
        control: &dyn PureCompileControl,
    ) -> Result<ResolvedFunctionBinding, FunctionBindingError> {
        let at = self.check_window_binding()?;
        assert_eq!(at, 1, "called the window finish before selection");
        let mut binding = sql_catalog![Window].finish_window_binding(original, args, control)?;
        if at == 1 {
            match self.fault {
                WindowFault::StaleRebound => {
                    binding.function_id =
                        novarocks_functions::FunctionId::try_new("test.window/stale-rebound/v1")
                            .unwrap();
                }
                WindowFault::ReboundArgument => {
                    // Preserve identity and overload, but contradict the actual
                    // already-coerced offset's complete value type.
                    let mut arguments = binding.selected.argument_types.to_vec();
                    arguments[1] =
                        FunctionArgumentType::Value(FunctionValueType::new(DataType::Int32, false));
                    binding.selected.argument_types =
                        novarocks_scalar_types::TypedFactSlice::from_pure_boxed(
                            arguments.into_boxed_slice(),
                        );
                }
                WindowFault::ReboundArity => {
                    binding.selected.argument_types =
                        novarocks_scalar_types::TypedFactSlice::from_pure_boxed(
                            binding.selected.argument_types[..1]
                                .to_vec()
                                .into_boxed_slice(),
                        );
                }
                WindowFault::Control(..) => {}
            }
        }
        Ok(binding)
    }
    fn contains_aggregate(&self, name: &str) -> bool {
        sql_catalog![Numeric, Value].contains_aggregate(name)
    }
    fn contains_window(&self, name: &str) -> bool {
        sql_catalog![Window].contains_window(name)
    }
    fn resolve_aggregate_signature(
        &self,
        name: &str,
        args: &[DataType],
        control: &dyn PureCompileControl,
    ) -> Result<ResolvedAggregateSignature, FunctionResolutionError> {
        sql_catalog![Numeric, Value].resolve_aggregate_signature(name, args, control)
    }
    fn resolve_aggregate_trusted(
        &self,
        name: &str,
        args: &[DataType],
        control: &dyn PureCompileControl,
    ) -> Result<ResolvedAggregateSignature, FunctionResolutionError> {
        sql_catalog![Numeric, Value].resolve_aggregate_trusted(name, args, control)
    }
    fn volatility(&self, name: &str) -> FunctionVolatility {
        sql_catalog![Numeric, Value].volatility(name)
    }
}

#[test]
fn window_canonical_exact_rebind_and_catalog_first_control_cause_never_retry() {
    for at in [0, 1] {
        for cause in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            let functions = FaultCatalog::new(WindowFault::Control(at, cause.clone()));
            let error = analyze(
                "SELECT lead(v,off64) OVER (ORDER BY v) FROM source",
                &SourceCatalog {
                    offset_nullable: false,
                },
                &functions,
            )
            .unwrap_err();
            assert_eq!(error.control_error(), Some(cause));
            assert_eq!(functions.windows.load(Ordering::SeqCst), at + 1);
        }
    }
    for fault in [
        WindowFault::StaleRebound,
        WindowFault::ReboundArgument,
        WindowFault::ReboundArity,
    ] {
        let functions = FaultCatalog::new(fault);
        let error = analyze(
            "SELECT lead(v,off64) OVER (ORDER BY v) FROM source",
            &SourceCatalog {
                offset_nullable: false,
            },
            &functions,
        )
        .unwrap_err();
        assert_eq!(error.kind(), AnalyzeErrorKind::TypeMismatch);
        assert!(error.span().is_some());
        assert_eq!(error.control_error(), None);
        assert_eq!(functions.windows.load(Ordering::SeqCst), 2);
    }
}

#[test]
fn window_builtin_narrow_offsets_keep_original_columns_and_nullable_canonical_casts() {
    for (name, offset, source_type, nullable) in [
        ("lead", "off", DataType::Int32, true),
        ("lag", "off16", DataType::Int16, false),
    ] {
        let query = analyze(
            &format!("SELECT {name}(v,{offset}) OVER (ORDER BY v) FROM source"),
            &SourceCatalog {
                offset_nullable: true,
            },
            sql_catalog![Window],
        )
        .unwrap();
        let expr = projection(&query, 0);
        let arguments = args(expr);
        assert_eq!(
            arguments[1].value_type,
            FunctionValueType::new(DataType::Int64, nullable)
        );
        let ExprKind::Cast {
            expr: source,
            target,
            ..
        } = &arguments[1].kind
        else {
            panic!("canonical column offset conversion");
        };
        assert_eq!(target, &DataType::Int64);
        assert_eq!(
            source.value_type,
            FunctionValueType::new(source_type, nullable)
        );
        let ExprKind::ColumnRef {
            column_id, column, ..
        } = &source.kind
        else {
            panic!("original offset column");
        };
        assert_eq!(column, offset);
        let QueryBody::Select(select) = &query.body else {
            panic!("select");
        };
        let Some(crate::analysis::Relation::Scan(scan)) = &select.from else {
            panic!("original scan");
        };
        let ordinal = scan
            .table
            .columns
            .iter()
            .position(|column| column.name == offset)
            .unwrap();
        assert_eq!(*column_id, scan.column_ids[ordinal]);
        assert_eq!(query.output_columns[0].value_type, expr.value_type);
    }
}

#[test]
fn window_builtin_bare_null_offset_selects_and_materializes_exact_i64_domain() {
    let query = analyze(
        "SELECT lead(v,NULL) OVER (ORDER BY v), lag(v,NULL) OVER (ORDER BY v) FROM source",
        &SourceCatalog {
            offset_nullable: false,
        },
        sql_catalog![Window],
    )
    .unwrap();
    for index in 0..2 {
        let expr = projection(&query, index);
        let arguments = args(expr);
        assert_eq!(
            arguments[1].value_type,
            FunctionValueType::new(DataType::Int64, true)
        );
        assert!(matches!(
            arguments[1].kind,
            ExprKind::Literal(crate::analysis::LiteralValue::Null)
        ));
        assert_eq!(
            expr.value_type,
            FunctionValueType::new(DataType::Int64, true)
        );
        assert_eq!(query.output_columns[index].value_type, expr.value_type);
    }
    // Check the initial declaration separately from the helper's final AST:
    // the actual built-in binding chooses I64(true) for a genuine Null source.
    let source = analyze(
        "SELECT v,NULL FROM source",
        &SourceCatalog {
            offset_nullable: false,
        },
        sql_catalog![Window],
    )
    .unwrap();
    let original = [projection(&source, 0), projection(&source, 1)]
        .into_iter()
        .map(|expr| {
            crate::analysis::function_argument(
                expr,
                crate::constant::test_constant_policy(),
                &Trace::default(),
            )
            .unwrap()
        })
        .collect::<Vec<_>>();
    let selected = sql_catalog![Window]
        .resolve_window_binding("lead", &original, &Trace::default())
        .unwrap();
    assert_eq!(
        selected.selected.argument_types[1],
        FunctionArgumentType::Value(FunctionValueType::new(DataType::Int64, true))
    );
    assert_eq!(
        projection(&source, 1).value_type,
        FunctionValueType::new(DataType::Null, true)
    );
}

#[test]
fn window_wide_rebound_gate_observes_original_nested_source_and_terminal_control() {
    let source = analyze(
        "SELECT wide FROM wide_source",
        &SourceCatalog {
            offset_nullable: false,
        },
        sql_catalog![Window],
    )
    .unwrap();
    let original = projection(&source, 0);
    let DataType::Struct(fields) = &original.value_type.data_type() else {
        panic!("actual provider Struct");
    };
    assert_eq!(fields.len(), 320);
    for (ordinal, field) in fields.iter().enumerate() {
        assert_eq!(field.name(), &format!("authored_{ordinal}"));
        assert_eq!(field.is_nullable(), ordinal % 2 == 0);
        assert!(field.metadata().as_arc().is_none());
    }
    for name in ["first_value", "last_value"] {
        let control = Trace::default();
        let (actual, binding) =
            bind(sql_catalog![Window], name, vec![original.clone()], &control).unwrap();
        assert_eq!(actual[0].value_type, original.value_type);
        assert_eq!(source_column(&actual[0]), source_column(original));
        assert_eq!(
            binding.selected.argument_types[0],
            FunctionArgumentType::Value(original.value_type.clone())
        );
        assert_eq!(
            binding.selected.result_type,
            FunctionResultType::Scalar(original.value_type.clone())
        );
        let trace = control.recorded();

        // The final zero-unit entry is the actual shared rebound gate's
        // scope. Earlier selection/shape/conversion scopes remain in the
        // full trace and every refusal prefix below; no synthetic two-call
        // prefix is assumed as shared gates evolve.
        assert!(trace.last().unwrap().1 > 0);
        let gate_entry = trace
            .iter()
            .rposition(|(phase, units)| {
                *phase == CompilePhase::FunctionSpecialization && *units == 0
            })
            .expect("actual final shared gate entry");
        let gate = &trace[gate_entry..];
        assert_eq!(
            gate.first(),
            Some(&(CompilePhase::FunctionSpecialization, 0))
        );
        assert!(gate.iter().any(|(_, units)| *units == 256));
        assert!(
            gate.last().unwrap().1 > 0,
            "positive completed exact-FVT tail before publication"
        );
        assert!(
            trace.iter().all(
                |(phase, units)| *phase == CompilePhase::FunctionSpecialization && *units <= 256
            )
        );
        for at in 0..trace.len() {
            for cause in [
                CompileControlError::Cancelled,
                CompileControlError::DeadlineExceeded,
                CompileControlError::ResourceExhausted,
            ] {
                let refused = Trace {
                    refusal: Some((at, cause.clone())),
                    ..Trace::default()
                };
                let error =
                    bind(sql_catalog![Window], name, vec![original.clone()], &refused).unwrap_err();
                assert_eq!(error.control_error(), Some(cause));
                assert_eq!(error.span(), None);
                assert_eq!(refused.recorded(), trace[..=at]);
            }
        }
    }
}

#[test]
fn complete_window_metadata_refuses_before_missing_names_or_catalog_lookup() {
    use novarocks_sql_parser::{ast::*, build};
    let functions = test_metadata![Window].clone();
    let source = crate::planning::catalog::PlannerMemoryCatalog::default();
    let control = crate::compiler::SqlCompileControl::unbounded();
    for profile in 1..10 {
        let sql = if profile >= 8 {
            "SELECT row_number() OVER (ROWS CURRENT ROW)"
        } else {
            "SELECT missing_function(missing_argument) OVER (ROWS CURRENT ROW) FROM missing_table"
        };
        let query = &novarocks_sql_parser::parser::parse_query(sql).unwrap();
        let mut query = query.clone();
        let span = query.span;
        let SetExpr::Select(select) = query.body.as_mut() else {
            panic!("select");
        };
        let SelectItem::SingleColumn(projection_column) = &mut select.projection[0] else {
            panic!("expression");
        };
        assert!(projection_column.alias.is_none(), "anonymous projection");
        let expression = &mut projection_column.expression;
        let Expr::FunctionCall(call) = expression else {
            panic!("function");
        };
        let mut window = call.window.take().unwrap();
        let ident = |name| build::ident_at(name, false, span);
        if profile == 8 {
            window = Window::Reference(WindowReference {
                name: ident("missing_window"),
                span,
            });
        } else {
            let Window::Specification(specification) = &mut window else {
                panic!("specification");
            };
            if profile == 9 {
                specification.existing_window_name = Some(ident("missing_inherited_window"));
            } else {
                let frame = specification.window_frame.as_mut().unwrap();
                match profile {
                    1 => {
                        frame.measures = vec![MeasureDefinition {
                            expression: build::identifier(ident("missing_measure")),
                            name: ident("m"),
                            span,
                        }]
                        .into()
                    }
                    2 => frame.after_match_skip_to = Some(SkipTo::Next { span }),
                    3 => {
                        frame.pattern_search_mode = Some(PatternSearchMode {
                            mode: PatternSearchModeKind::Seek,
                            span,
                        })
                    }
                    4 => {
                        frame.pattern = Some(RowPattern::Variable {
                            name: ident("A"),
                            span,
                        })
                    }
                    5 => {
                        frame.subsets = vec![SubsetDefinition {
                            name: ident("U"),
                            identifiers: vec![ident("A")],
                            span,
                        }]
                        .into()
                    }
                    6 => {
                        frame.variable_definitions = vec![VariableDefinition {
                            name: ident("A"),
                            expression: build::identifier(ident("missing_definition")),
                            span,
                        }]
                        .into()
                    }
                    7 => {}

                    _ => unreachable!("bounded metadata profiles"),
                }
            }
        }
        call.window = Some(window);
        if profile == 7 {
            let window = call.window.take().unwrap();
            *expression = Expr::WindowOperation(AstBox::new(WindowOperation {
                name: ident("missing_measure"),
                window,
                span,
            }));
        }
        let error = super::super::analyze_with_function_catalog_and_sql_semantics(
            &query,
            &source,
            "default",
            &functions,
            &crate::sql_mode::SqlSemanticSettings::default(),
            crate::constant::test_constant_policy(),
            &control,
        )
        .map(|result| result.0)
        .unwrap_err();
        if matches!(profile, 8 | 9) {
            assert_eq!(error.kind(), AnalyzeErrorKind::InvalidWindowReference);
            assert!(error.message().contains("Cannot resolve WINDOW name"));
            continue;
        }
        assert_eq!(
            error.kind(),
            crate::analyze_error::AnalyzeErrorKind::UnsupportedExpression,
            "profile {profile}: {error}"
        );
        let message = error.to_string();
        let expected = match profile {
            1..=6 => "pattern recognition",
            7 => "window operations",

            _ => unreachable!(),
        };
        assert!(message.contains(expected), "profile {profile}: {message}");
    }
}

#[test]
fn named_windows_share_input_keys_but_each_call_has_its_own_frame() {
    let source = SourceCatalog {
        offset_nullable: false,
    };
    let query = analyze(
        r#"SELECT first_value(v) OVER framed,
                   last_value(v) OVER ("W" ROWS CURRENT ROW),
                   lead(v) OVER w, v AS off
            FROM source
            WINDOW p AS (PARTITION BY d), w AS (p ORDER BY off DESC NULLS LAST),
                   framed AS (w ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)
            ORDER BY row_number() OVER w"#,
        &source,
        sql_catalog![Window, Conversion],
    )
    .unwrap();
    let crate::analysis::QuerySortKey::Computed(sort) = &query.order_by[0].key else {
        panic!("computed window sort key")
    };
    for (expr, start) in [
        (
            projection(&query, 0),
            Some(novarocks_scalar_types::WindowBound::Preceding(())),
        ),
        (
            projection(&query, 1),
            Some(novarocks_scalar_types::WindowBound::CurrentRow),
        ),
        (projection(&query, 2), None),
        (sort, None),
    ] {
        let ExprKind::WindowCall {
            partition_by,
            order_by,
            window_frame,
            ..
        } = &expr.kind
        else {
            panic!("window call")
        };
        assert_eq!(partition_by.len(), 1);
        assert_eq!(source_column(&partition_by[0]).1, "d");
        assert_eq!(order_by.len(), 1);
        assert_eq!(source_column(&order_by[0].expr).1, "off");
        assert_eq!(order_by[0].expr.value_type.data_type(), &DataType::Int32);
        assert!(!order_by[0].asc && !order_by[0].nulls_first);
        let Some(start) = start else {
            assert!(window_frame.is_none());
            continue;
        };
        let frame = window_frame.as_ref().unwrap();
        assert_eq!(frame.frame_type, WindowFrameType::Rows);
        assert_eq!(frame.start.shape(), start);
        assert_eq!(
            frame.end.shape(),
            novarocks_scalar_types::WindowBound::CurrentRow
        );
    }
}

#[test]
fn named_window_scope_and_inheritance_errors_are_local_to_each_select() {
    use AnalyzeErrorKind::*;
    let source = SourceCatalog {
        offset_nullable: false,
    };
    let functions = sql_catalog![Window, Conversion];
    for (sql, expected) in [
        (
            "SELECT 1 WINDOW w AS (later), later AS ()",
            InvalidWindowReference,
        ),
        ("SELECT 1 WINDOW w AS (w)", InvalidWindowReference),
        (
            r#"SELECT row_number() OVER "w" WINDOW w AS ()"#,
            InvalidWindowReference,
        ),
        (
            "SELECT row_number() OVER (w PARTITION BY 1) WINDOW w AS ()",
            InvalidPartitionBy,
        ),
        (
            "SELECT 1 WINDOW w AS (ORDER BY 1 ROWS CURRENT ROW), x AS (w ORDER BY 1)",
            InvalidOrderBy,
        ),
        (
            "SELECT row_number() OVER (w) WINDOW w AS (ROWS CURRENT ROW)",
            InvalidWindowReference,
        ),
        ("SELECT 1 WINDOW w AS (ORDER BY missing)", UnknownColumn),
        (
            "SELECT lead(v) OVER w FROM source WINDOW w AS ()",
            MissingOrderBy,
        ),
        (
            "SELECT lag(v) OVER w FROM source WINDOW w AS (ORDER BY v ROWS CURRENT ROW)",
            InvalidWindowFrame,
        ),
        (
            "SELECT 1 WINDOW w AS (ORDER BY row_number() OVER ())",
            NestedWindow,
        ),
        (
            "SELECT row_number() OVER (PARTITION BY row_number() OVER ())",
            NestedWindow,
        ),
        (
            "SELECT 1 WINDOW w AS (ROWS row_number() OVER () PRECEDING)",
            NestedWindow,
        ),
        (
            "SELECT 1 WINDOW w AS () UNION ALL SELECT row_number() OVER w",
            InvalidWindowReference,
        ),
        (
            "SELECT row_number() OVER w FROM (SELECT 1 AS v WINDOW w AS ()) t",
            InvalidWindowReference,
        ),
        (
            "SELECT (SELECT row_number() OVER w) WINDOW w AS ()",
            InvalidWindowReference,
        ),
    ] {
        let error = analyze(sql, &source, functions).expect_err(sql);
        assert_eq!(error.kind(), expected, "{sql}: {error}");
    }
    let query = analyze(
        "SELECT lead(v) OVER w FROM (SELECT first_value(v) OVER w AS v FROM source WINDOW w AS (ROWS CURRENT ROW)) t WINDOW w AS (ORDER BY v)",
        &source, functions,
    ).expect("the outer SELECT owns its own w");
    assert!(matches!(
        projection(&query, 0).kind,
        ExprKind::WindowCall { .. }
    ));
}

#[test]
fn named_windows_apply_the_same_placement_rules_as_inline_windows() {
    let source = SourceCatalog {
        offset_nullable: true,
    };
    let functions = sql_catalog![Window, Aggregate, Conversion, Value];
    for (sql, expected) in [
        (
            "SELECT row_number() OVER w WINDOW w AS (ROWS CURRENT ROW)",
            AnalyzeErrorKind::InvalidWindowFrame,
        ),
        (
            "SELECT rank() RESPECT NULLS OVER w WINDOW w AS (ORDER BY 1)",
            AnalyzeErrorKind::NullTreatmentNotAllowed,
        ),
        (
            "SELECT dense_rank() IGNORE NULLS OVER (ORDER BY 1)",
            AnalyzeErrorKind::NullTreatmentNotAllowed,
        ),
        (
            "SELECT 1 WHERE nth_value(true,1) OVER w WINDOW w AS ()",
            AnalyzeErrorKind::ExpressionNotScalar,
        ),
        (
            "SELECT 1 GROUP BY nth_value(1,1) OVER w WINDOW w AS ()",
            AnalyzeErrorKind::ExpressionNotScalar,
        ),
        (
            "SELECT nth_value(1,1) OVER w GROUP BY 1 WINDOW w AS ()",
            AnalyzeErrorKind::ExpressionNotScalar,
        ),
        (
            "SELECT 1 HAVING nth_value(true,1) OVER w WINDOW w AS ()",
            AnalyzeErrorKind::NestedWindow,
        ),
        (
            "SELECT nth_value(v,1) OVER w FROM source WINDOW w AS () ORDER BY sum(v)",
            AnalyzeErrorKind::ExpressionNotAggregate,
        ),
        (
            "SELECT 1 FROM source WINDOW w AS () ORDER BY nth_value(v,1) OVER w, sum(v)",
            AnalyzeErrorKind::ExpressionNotAggregate,
        ),
    ] {
        let error = analyze(sql, &source, functions).unwrap_err();
        assert_eq!(error.kind(), expected, "{sql}: {error}");
    }
}

#[test]
fn named_windows_validate_all_inputs_but_only_used_aggregates_group_rows() {
    let source = SourceCatalog {
        offset_nullable: false,
    };
    let functions = sql_catalog![Window, Aggregate, Conversion];
    for (value, grouped) in [
        ("1", false),
        ("row_number() OVER x", true),
        ("first_value(1) OVER (x)", true),
    ] {
        let sql = format!("SELECT {value} FROM source WINDOW w AS (ORDER BY sum(v)), x AS (w)");
        let query = analyze(&sql, &source, functions).unwrap();
        let QueryBody::Select(select) = query.body else {
            panic!("select")
        };
        assert_eq!(select.has_aggregation, grouped, "{sql}");
    }
    for sql in [
        "SELECT sum(v) FROM source WINDOW w AS (ORDER BY off)",
        "SELECT 1 FROM source GROUP BY d WINDOW w AS (PARTITION BY v)",
        "SELECT sum(v) FROM source WINDOW w AS (ROWS off PRECEDING)",
        "SELECT 1 FROM source WINDOW w AS (ORDER BY off) ORDER BY sum(v)",
    ] {
        let error = analyze(sql, &source, functions).expect_err(sql);
        assert_eq!(
            error.kind(),
            AnalyzeErrorKind::ExpressionNotAggregate,
            "{sql}: {error}"
        );
    }
}

#[test]
fn named_window_subqueries_only_reach_apply_when_the_definition_is_used() {
    let source = SourceCatalog {
        offset_nullable: false,
    };
    let functions = sql_catalog![Window, Conversion];
    for (values, expected) in [
        ("1", 0),
        ("row_number() OVER w, first_value(v) OVER (w)", 1),
    ] {
        let sql = format!(
            "SELECT {values} FROM source WINDOW w AS (ORDER BY (SELECT row_number() OVER ()))"
        );
        let query = analyze(&sql, &source, functions).unwrap();
        let QueryBody::Select(select) = query.body else {
            panic!("select")
        };
        assert_eq!(select.apply_specs.len(), expected, "{sql}");
        assert!(matches!(
            select.from,
            Some(crate::analysis::Relation::Scan(_))
        ));
        for item in &select.projection {
            assert!(!super::super::contains_subquery_placeholder(&item.expr));
        }
    }
}

#[test]
fn named_windows_use_the_same_canonical_names_for_validation_and_references() {
    use novarocks_sql_parser::{ValidateError, parser::parse_statement, validate_statement};
    let repeated = parse_statement(r#"SELECT 1 WINDOW w AS (), "W" AS ()"#).unwrap();
    assert!(matches!(
        validate_statement(&repeated),
        Err(ValidateError::DuplicateWindowName { .. })
    ));
    let distinct = parse_statement(r#"SELECT 1 WINDOW w AS (), "w" AS ()"#).unwrap();
    validate_statement(&distinct).unwrap();
}

#[test]
fn typeof_keeps_original_window_resolution() {
    let source = SourceCatalog {
        offset_nullable: false,
    };
    let functions = test_metadata![Value, Window].clone();
    for window in ["missing_window", "(missing_window)", "(GROUPS CURRENT ROW)"] {
        let direct = format!("SELECT CAST(row_number() OVER {window} AS INT)");
        let inspected = format!("SELECT typeof(CAST(row_number() OVER {window} AS INT))");
        let direct = analyze(&direct, &source, &functions).expect_err("invalid window");
        let inspected =
            analyze(&inspected, &source, &functions).expect_err("invalid inspected window");
        assert_eq!(inspected.kind(), direct.kind());
        assert_eq!(inspected.message(), direct.message());
    }
}

#[test]
fn distinct_windows_resolve_the_public_signature_before_order_and_check_pruned_columns() {
    let source = SourceCatalog {
        offset_nullable: false,
    };
    let functions = sql_catalog![Window, Aggregate, Value, Numeric, Conversion];
    use AnalyzeErrorKind::*;
    for (expr, kind) in [
        (
            "count(DISTINCT v, off ORDER BY missing) OVER ()",
            UnknownFunction,
        ),
        ("count_if(DISTINCT v) OVER ()", UnknownFunction),
        (
            "every(DISTINCT true ORDER BY missing) OVER ()",
            UnknownColumn,
        ),
        (
            "min_by(DISTINCT v, off ORDER BY missing) OVER ()",
            UnknownColumn,
        ),
        (
            "max_by(DISTINCT v, off) IGNORE NULLS OVER ()",
            NullTreatmentNotAllowed,
        ),
        (
            "bool_or(DISTINCT true) FILTER (WHERE true) OVER ()",
            UnsupportedExpression,
        ),
        ("min(DISTINCT row_number() OVER ()) OVER ()", NestedWindow),
        (
            "max(DISTINCT v ORDER BY off) OVER () GROUP BY v",
            ExpressionNotAggregate,
        ),
        ("count(DISTINCT v ORDER BY missing) OVER ()", UnknownColumn),
        ("count(DISTINCT v ORDER BY j) OVER ()", TypeMismatch),
        (
            "count(DISTINCT v ORDER BY off) OVER () GROUP BY v",
            ExpressionNotAggregate,
        ),
        ("count(DISTINCT v ORDER BY off)", ExpressionNotInDistinct),
        (
            "count(DISTINCT v) IGNORE NULLS OVER ()",
            NullTreatmentNotAllowed,
        ),
        (
            "count(DISTINCT v) FILTER (WHERE true) OVER ()",
            UnsupportedExpression,
        ),
        ("count(DISTINCT row_number() OVER ()) OVER ()", NestedWindow),
    ] {
        let (expr, group) = expr
            .split_once(" GROUP BY ")
            .map_or((expr, String::new()), |(call, keys)| {
                (call, format!(" GROUP BY {keys}"))
            });
        let sql = format!("SELECT {expr} FROM source{group}");
        let error = analyze(&sql, &source, functions).unwrap_err();
        assert_eq!(error.kind(), kind, "{sql}: {error}");
    }
    for sql in [
        "SELECT count(DISTINCT v ORDER BY max(off)) OVER () FROM source GROUP BY v",
        "SELECT count(DISTINCT v ORDER BY v) FROM source",
        "SELECT count(DISTINCT v ORDER BY off) OVER () FROM source",
    ] {
        analyze(sql, &source, functions).unwrap();
    }
}

#[test]
fn bitwise_window_modifiers_are_validated_before_pruning() {
    let source = SourceCatalog {
        offset_nullable: false,
    };
    let functions = sql_catalog![Window, Aggregate, Value, Numeric, Conversion];
    for (call, expected) in [
        (
            "bitwise_or_agg(v) IGNORE NULLS OVER ()",
            AnalyzeErrorKind::NullTreatmentNotAllowed,
        ),
        (
            "bitwise_or_agg(v) RESPECT NULLS OVER ()",
            AnalyzeErrorKind::NullTreatmentNotAllowed,
        ),
        (
            "checksum(v) FILTER (WHERE true) RESPECT NULLS OVER ()",
            AnalyzeErrorKind::UnsupportedExpression,
        ),
        (
            "bitwise_and_agg(v ORDER BY row_number() OVER ()) RESPECT NULLS OVER ()",
            AnalyzeErrorKind::NestedWindow,
        ),
        (
            "checksum(row_number() OVER ()) OVER ()",
            AnalyzeErrorKind::NestedWindow,
        ),
        (
            "bitwise_or_agg(v ORDER BY j) OVER ()",
            AnalyzeErrorKind::TypeMismatch,
        ),
        (
            "bitwise_xor_agg(DISTINCT v ORDER BY off) ",
            AnalyzeErrorKind::ExpressionNotInDistinct,
        ),
        ("bitwise_xor_agg(text)", AnalyzeErrorKind::UnknownFunction),
    ] {
        let sql = format!("SELECT {call} FROM source");
        let error = analyze(&sql, &source, functions).unwrap_err();
        assert_eq!(error.kind(), expected, "{sql}: {error}");
        let span = error.span().expect("source span");
        if expected == AnalyzeErrorKind::NestedWindow {
            assert_eq!(&sql[span.start()..span.end()], "row_number() OVER ()");
        }
    }
}

#[test]
fn bitwise_window_keeps_suffix_ordering_and_row_domain() {
    let query = analyze(
        "SELECT bitwise_xor_agg(DISTINCT off ORDER BY v DESC) OVER (
            ORDER BY v ASC NULLS LAST ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING
        ) FROM source",
        &SourceCatalog {
            offset_nullable: false,
        },
        sql_catalog![Aggregate, Conversion],
    )
    .unwrap();
    let ExprKind::WindowCall {
        args,
        binding,
        order_by,
        distinct,
        window_frame,
        ..
    } = &projection(&query, 0).kind
    else {
        panic!("aggregate window");
    };
    assert!(*distinct);
    assert_eq!(args[0].value_type.data_type(), &DataType::Int64);
    assert_eq!(binding.selected.argument_types.len(), 1);
    assert!(order_by[0].asc);
    assert!(!order_by[0].nulls_first);
    let frame = window_frame.as_ref().unwrap();
    assert_eq!(
        frame.start.shape(),
        novarocks_scalar_types::WindowBound::CurrentRow
    );
    assert_eq!(
        frame.end.shape(),
        novarocks_scalar_types::WindowBound::UnboundedFollowing
    );
}

#[test]
fn bitwise_window_grouping_checks_pruned_ordering_and_both_frame_offsets() {
    let source = SourceCatalog {
        offset_nullable: false,
    };
    let functions = sql_catalog![Aggregate, Conversion, Window];
    for call in [
        "bitwise_or_agg(v ORDER BY off) OVER ()",
        "bitwise_or_agg(v) OVER (PARTITION BY off)",
        "bitwise_or_agg(v) OVER (ORDER BY off)",
        "bitwise_or_agg(v) OVER (ROWS BETWEEN off PRECEDING AND CURRENT ROW)",
        "bitwise_or_agg(v) OVER (ROWS BETWEEN CURRENT ROW AND off FOLLOWING)",
    ] {
        let sql = format!("SELECT {call} FROM source GROUP BY v");
        let error = analyze(&sql, &source, functions).unwrap_err();
        assert_eq!(
            error.kind(),
            AnalyzeErrorKind::ExpressionNotAggregate,
            "{sql}: {error}"
        );
    }
}

#[test]
fn bitwise_window_accepts_only_valid_grouping_masks_before_order_pruning() {
    let source = SourceCatalog {
        offset_nullable: false,
    };
    let functions = sql_catalog![Aggregate, Conversion, Value, Numeric];
    let query = |column: &str| {
        format!(
            "SELECT bitwise_or_agg(v ORDER BY grouping({column})) OVER () \
             FROM source GROUP BY ROLLUP(v)"
        )
    };
    analyze(&query("v"), &source, functions).expect("the grouping mask is a window input");
    let error = analyze(&query("off"), &source, functions).unwrap_err();
    assert_eq!(error.kind(), AnalyzeErrorKind::InvalidArgument);
}

#[test]
fn bitwise_window_dynamic_offsets_read_the_post_grouping_scope() {
    let source = SourceCatalog {
        offset_nullable: false,
    };
    let functions = sql_catalog![Aggregate, Conversion, Value, Numeric, Window];
    for (start, end, group, expected) in [
        (
            "sum(v)",
            "off64",
            "",
            Some(AnalyzeErrorKind::ExpressionNotAggregate),
        ),
        (
            "source.off64",
            "sum(v)",
            "",
            Some(AnalyzeErrorKind::ExpressionNotAggregate),
        ),
        (
            "sum(v)",
            "off64 + 1",
            " GROUP BY v",
            Some(AnalyzeErrorKind::ExpressionNotAggregate),
        ),
        ("sum(v)", "source.off64", " GROUP BY off64", None),
        ("off64 + 1", "sum(v)", " GROUP BY off64 + 1", None),
    ] {
        let sql = format!(
            "SELECT bitwise_or_agg(BIGINT '1') OVER (
             ROWS BETWEEN {start} PRECEDING AND {end} FOLLOWING) FROM source{group}"
        );
        let result = analyze(&sql, &source, functions);
        assert_eq!(
            result.as_ref().err().map(|e| e.kind()),
            expected,
            "{sql}: {:?}",
            result.err()
        );
    }
}

#[test]
fn bitwise_grouped_order_compares_original_column_before_bigint_widening() {
    let source = SourceCatalog {
        offset_nullable: false,
    };
    let functions = sql_catalog![Aggregate, Conversion];
    for key in ["off", "source.off"] {
        let sql = format!("SELECT bitwise_xor_agg(DISTINCT off ORDER BY {key}) FROM source");
        let query = analyze(&sql, &source, functions).unwrap();
        let ExprKind::AggregateCall {
            args,
            distinct,
            order_by,
            ..
        } = &projection(&query, 0).kind
        else {
            panic!("aggregate");
        };
        assert!(*distinct);
        assert_eq!(args[0].value_type.data_type(), &DataType::Int64);
        assert!(order_by.is_empty());
    }
}

#[test]
fn statistical_windows_preserve_frame_direction_and_null_placement_after_pruning() {
    for (start, end, bounds) in [
        (
            novarocks_scalar_types::WindowBound::UnboundedPreceding,
            novarocks_scalar_types::WindowBound::CurrentRow,
            "UNBOUNDED PRECEDING AND CURRENT ROW",
        ),
        (
            novarocks_scalar_types::WindowBound::CurrentRow,
            novarocks_scalar_types::WindowBound::UnboundedFollowing,
            "CURRENT ROW AND UNBOUNDED FOLLOWING",
        ),
    ] {
        let sql = format!(
            "SELECT regr_slope(v,off ORDER BY off DESC) OVER (
          ORDER BY v ASC NULLS LAST ROWS BETWEEN {bounds}) FROM source"
        );
        let query = analyze(
            &sql,
            &SourceCatalog {
                offset_nullable: true,
            },
            sql_catalog![Aggregate, Conversion],
        )
        .unwrap();
        let ExprKind::WindowCall {
            args,
            binding,
            order_by,
            window_frame,
            ..
        } = &projection(&query, 0).kind
        else {
            panic!()
        };
        assert_eq!(args.len(), 2);
        assert!(
            args.iter()
                .all(|x| x.value_type.data_type() == &DataType::Float32)
        );
        assert_eq!(binding.selected.argument_types.len(), 2);
        assert_eq!(order_by.len(), 1);
        assert!(order_by[0].asc);
        assert!(!order_by[0].nulls_first);
        let frame = window_frame.as_ref().unwrap();
        assert_eq!(frame.start.shape(), start);
        assert_eq!(frame.end.shape(), end);
    }
}

#[test]
fn distinct_by_resolves_the_orderable_key_before_function_order() {
    let source = SourceCatalog {
        offset_nullable: true,
    };
    let functions = sql_catalog![Window, Aggregate, Collection, Value, Numeric, Conversion];
    for expression in [
        "max_by(DISTINCT v, MAP(ARRAY[v], ARRAY[off]) ORDER BY missing)",
        "min(DISTINCT MAP(ARRAY[v], ARRAY[off]) ORDER BY missing)",
    ] {
        let sql = format!("SELECT {expression} OVER () FROM source");
        assert_eq!(
            analyze(&sql, &source, functions).unwrap_err().kind(),
            AnalyzeErrorKind::UnknownFunction
        );
    }
    analyze(
        "SELECT max_by(DISTINCT MAP(ARRAY[v], ARRAY[off]), v) OVER () FROM source",
        &source,
        functions,
    )
    .expect("MAP is comparable as a payload");
}

#[test]
fn map_aggregate_windows_only_retain_multimap_order_channels() {
    for (call, logical, retained) in [
        ("histogram(DISTINCT off ORDER BY v DESC)", 1, 0),
        ("map_union(MAP(ARRAY[v],ARRAY[off]) ORDER BY v DESC)", 1, 0),
        ("multimap_agg(DISTINCT d,off ORDER BY v DESC)", 2, 1),
    ] {
        let sql = format!(
            "SELECT {call} OVER (ORDER BY v ASC NULLS LAST ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) FROM source"
        );
        let query = analyze(
            &sql,
            &SourceCatalog {
                offset_nullable: true,
            },
            sql_catalog![Aggregate, Collection, Value, Conversion],
        )
        .unwrap();
        let ExprKind::WindowCall {
            args,
            binding,
            order_by,
            window_frame,
            ..
        } = &projection(&query, 0).kind
        else {
            panic!("expected {call} over a window");
        };
        assert_eq!(args.len(), logical);
        assert_eq!(
            binding.selected.argument_types.len(),
            logical + retained,
            "{call}"
        );
        assert!(order_by[0].asc && !order_by[0].nulls_first);
        let frame = window_frame.as_ref().unwrap();
        assert_eq!(
            frame.start.shape(),
            novarocks_scalar_types::WindowBound::CurrentRow
        );
        assert_eq!(
            frame.end.shape(),
            novarocks_scalar_types::WindowBound::UnboundedFollowing
        );
    }
}
