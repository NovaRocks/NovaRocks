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
//! Actual analysis/request-snapshot admission probes; not a complete support seal.
use arrow::datatypes::DataType;
use novarocks_functions::{
    FunctionArgument, FunctionBindingError, FunctionKind, FunctionSpecializationFailure,
    FunctionValueType, ResolvedFunctionBinding,
};
use novarocks_scalar_types::{CompileControlError, PureCompileControl};
use novarocks_sql::compiler::{SqlCompileControl, SqlFunctionCatalog};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

fn argument(dtype: DataType) -> FunctionArgument {
    FunctionArgument::Value {
        value_type: FunctionValueType::new(dtype, true),
        constant: None,
    }
}
fn array_argument() -> FunctionArgument {
    argument(DataType::List(Arc::new(arrow::datatypes::Field::new(
        "item",
        DataType::Int64,
        true,
    ))))
}
fn json_get_arguments() -> [FunctionArgument; 2] {
    [argument(DataType::Utf8), argument(DataType::Utf8)]
}

#[test]
fn sql_presence_candidate_snapshot_keeps_exact_bindings_and_table_owner_separate() {
    let original = novarocks_sql::compiler::SqlFunctionCatalog::snapshot(
        novarocks_builtin_functions::builtin_engine_function_catalog(),
    );
    let scoped = original.snapshot_for_scalar_presence();
    let again = scoped.snapshot().snapshot_for_scalar_presence();
    let control = SqlCompileControl::unbounded();
    for (name, args) in [
        ("reverse", [argument(DataType::Utf8)]),
        ("array_sort", [array_argument()]),
    ] {
        let original_binding = original
            .resolve_scalar_binding(name, &args, &control)
            .unwrap();
        assert_eq!(
            original_binding.admitted_execution_abi, None,
            "original declaration is not admission"
        );
        let actual_abi = original
            .pure_overload_declaration_observed(
                &original_binding.function_id,
                original_binding.kind,
                &original_binding.selected.overload,
                &control,
            )
            .unwrap()
            .implementation()
            .abi;
        // Scoped admission adds the real installed ABI without replacing source facts.
        let mut expected = original_binding.clone();
        expected.admitted_execution_abi = Some(actual_abi);
        for scope in [scoped.as_ref(), again.as_ref()] {
            let mut admitted = scope.resolve_scalar_binding(name, &args, &control).unwrap();
            assert_eq!(admitted.admitted_execution_abi, Some(actual_abi));
            assert_eq!(admitted, expected);
            // Only the independently checked admission refinement differs. Every
            // original function, selected signature, semantics and source fact stays.
            admitted.admitted_execution_abi = None;
            assert_eq!(admitted, original_binding);
        }
    }
    // GET_JSON_INT has a selectable declaration without a pure owner.
    let args = json_get_arguments();
    let bound = original
        .resolve_scalar_binding("get_json_int", &args, &control)
        .unwrap();
    for scope in [scoped.as_ref(), again.as_ref()] {
        assert!(
            matches!(scope.resolve_scalar_binding("get_json_int", &args, &control), Err(FunctionBindingError::UnavailableImplementation(ref id)) if id == &bound.selected.overload)
        );
    }
    // This uses the actual registered table owner, separately from scalar admission.
    let bounds = [array_argument()];
    let table = original
        .resolve_table_binding("unnest", &bounds, &control)
        .unwrap();
    assert_eq!(table.kind, FunctionKind::Table);
    assert_eq!(table.admitted_execution_abi, None);
    let actual_table_abi = original
        .pure_overload_declaration_observed(
            &table.function_id,
            table.kind,
            &table.selected.overload,
            &control,
        )
        .unwrap()
        .implementation()
        .abi;
    for scope in [scoped.as_ref(), again.as_ref()] {
        let mut admitted = scope
            .resolve_table_binding("unnest", &bounds, &control)
            .unwrap();
        assert_eq!(admitted.admitted_execution_abi, Some(actual_table_abi));
        // The actual table implementation author establishes the admission
        // refinement independently; all original complete binding facts agree.
        admitted.admitted_execution_abi = None;
        assert_eq!(admitted, table);
    }
}

#[test]
fn sql_presence_candidate_exact_selected_loan_cannot_bypass_missing_owner() {
    let original = novarocks_sql::compiler::SqlFunctionCatalog::snapshot(
        novarocks_builtin_functions::builtin_engine_function_catalog(),
    );
    let scoped = original.snapshot_for_scalar_presence();
    let control = SqlCompileControl::unbounded();
    let args = json_get_arguments();
    let bound = original
        .resolve_scalar_binding("get_json_int", &args, &control)
        .unwrap();
    let request = novarocks_functions::FunctionBindingRequest {
        arguments: &args,
        logical_argument_count: args.len(),
        expected_result_type: None,
    };
    original
        .select_exact_overload_observed(
            &bound.function_id,
            bound.kind,
            &bound.selected.overload,
            request,
            &control,
        )
        .unwrap();
    assert!(matches!(scoped.select_exact_overload_observed(
        &bound.function_id, bound.kind, &bound.selected.overload, request, &control,
    ), Err(FunctionBindingError::UnavailableImplementation(ref id)) if id == &bound.selected.overload));
}

#[derive(Clone, Debug)]
struct RefusePresence {
    original: Arc<dyn SqlFunctionCatalog>,
    cause: CompileControlError,
    calls: Arc<AtomicUsize>,
}
impl SqlFunctionCatalog for RefusePresence {
    fn snapshot(&self) -> Arc<dyn SqlFunctionCatalog> {
        Arc::new(self.clone())
    }
    fn pure_overload_declaration_observed<'a>(
        &'a self,
        _: &novarocks_functions::FunctionId,
        _: FunctionKind,
        _: &novarocks_functions::FunctionOverloadId,
        _: &dyn PureCompileControl,
    ) -> Result<novarocks_functions::PureOverloadDeclaration<'a>, FunctionSpecializationFailure>
    {
        self.calls.fetch_add(1, Ordering::Relaxed);
        Err(FunctionSpecializationFailure::Control(self.cause.clone()))
    }
    fn resolve_scalar_signature(
        &self,
        name: &str,
        types: &[DataType],
        control: &dyn PureCompileControl,
    ) -> Result<
        novarocks_functions::ResolvedFunctionSignature,
        novarocks_functions::FunctionResolutionError,
    > {
        self.original.resolve_scalar_signature(name, types, control)
    }
    fn resolve_scalar_binding(
        &self,
        name: &str,
        args: &[FunctionArgument],
        control: &dyn PureCompileControl,
    ) -> Result<ResolvedFunctionBinding, FunctionBindingError> {
        self.original.resolve_scalar_binding(name, args, control)
    }
    fn contains_aggregate(&self, name: &str) -> bool {
        self.original.contains_aggregate(name)
    }
    fn resolve_aggregate_signature(
        &self,
        name: &str,
        types: &[DataType],
        control: &dyn PureCompileControl,
    ) -> Result<
        novarocks_functions::ResolvedAggregateSignature,
        novarocks_functions::FunctionResolutionError,
    > {
        self.original
            .resolve_aggregate_signature(name, types, control)
    }
    fn resolve_aggregate_trusted(
        &self,
        name: &str,
        types: &[DataType],
        control: &dyn PureCompileControl,
    ) -> Result<
        novarocks_functions::ResolvedAggregateSignature,
        novarocks_functions::FunctionResolutionError,
    > {
        self.original
            .resolve_aggregate_trusted(name, types, control)
    }
    fn volatility(&self, name: &str) -> novarocks_functions::FunctionVolatility {
        self.original.volatility(name)
    }
}
#[test]
fn sql_presence_candidate_declared_owner_control_is_first_cause_without_later_admission() {
    for cause in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        let calls = Arc::new(AtomicUsize::new(0));
        let original = RefusePresence {
            original: novarocks_sql::compiler::SqlFunctionCatalog::snapshot(
                novarocks_builtin_functions::builtin_engine_function_catalog(),
            ),
            cause: cause.clone(),
            calls: Arc::clone(&calls),
        };
        let args = [argument(DataType::Utf8)];
        let scoped = original.snapshot_for_scalar_presence();
        assert!(
            matches!(scoped.resolve_scalar_binding("reverse", &args, &SqlCompileControl::unbounded()), Err(FunctionBindingError::Control(actual)) if actual == cause)
        );
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        // Original mode continues to use the actual unprojected resolver, not the failing loan.
        original
            .resolve_scalar_binding("reverse", &args, &SqlCompileControl::unbounded())
            .unwrap();
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }
}

#[test]
fn retired_trc_6d_names_are_unknown_to_sql_analysis() {
    use novarocks_functions::FunctionKind;
    use novarocks_functions::FunctionVisibility;
    use novarocks_sql::{
        analyze_error::AnalyzeErrorKind,
        compiler::{
            SessionOptimizerSettings, SqlAnalyzeRequest, SqlCompileError, SqlCompileIntent,
            SqlCompiler, SqlPlannerTableSnapshot, SqlPlanningEnvironment, SqlSessionContext,
            SqlStatementInput,
        },
        planning::catalog::PlannerMemoryCatalog,
    };

    let installed = crate::fixtures::product_functions();
    let catalog = novarocks_builtin_functions::builtin_engine_function_catalog();
    let tables = PlannerMemoryCatalog::default();
    let snapshot = SqlPlannerTableSnapshot::new(&tables);
    let analyze = |sql: &str| -> Result<(), SqlCompileError> {
        SqlCompiler::analyze(SqlAnalyzeRequest::new(
            SqlStatementInput::parsed_query(novarocks_sql_testkit::parse_query(sql)),
            SqlCompileIntent::Query,
            SqlSessionContext {
                sql_semantics: Default::default(),
                current_catalog: None,
                current_database: "fixture".into(),
                optimizer_settings: SessionOptimizerSettings {
                    enable_materialized_view_rewrite: Some(false),
                    enable_common_subexpr_reuse: Some(false),
                    ..Default::default()
                },
            },
            SqlPlanningEnvironment::Distributed,
            &snapshot,
            catalog,
            installed.clone(),
            None,
            novarocks_sql_testkit::sql_fixture_constant_policy(),
            SqlCompileControl::unbounded(),
        ))?
        .into_pending()?;
        Ok(())
    };
    for name in [
        "__iceberg_transform_bucket",
        "__iceberg_transform_day",
        "__iceberg_transform_hour",
        "__iceberg_transform_identity",
        "__iceberg_transform_month",
        "__iceberg_transform_truncate",
        "__iceberg_transform_void",
        "__iceberg_transform_year",
        "aes_decrypt",
        "aes_encrypt",
        "append_trailing_char_if_absent",
        "approx_cosine_similarity",
        "approx_count_distinct_hll_sketch",
        "approx_l2_distance",
        "array_avg",
        "array_contains_all",
        "array_cum_sum",
        "array_difference",
        "array_sortby",
        "array_sum",
        "array_top_n",
        "array_unique_agg",
        "bit_length",
        "bitmap_agg",
        "bitmap_and",
        "bitmap_andnot",
        "bitmap_contains",
        "bitmap_count",
        "bitmap_empty",
        "bitmap_from_binary",
        "bitmap_from_string",
        "bitmap_has_any",
        "bitmap_intersect",
        "bitmap_max",
        "bitmap_min",
        "bitmap_or",
        "bitmap_subset_in_range",
        "bitmap_subset_limit",
        "bitmap_to_array",
        "bitmap_to_base64",
        "bitmap_to_binary",
        "bitmap_to_string",
        "bitmap_union",
        "bitmap_union_count",
        "bitmap_union_int",
        "bitmap_xor",
        "cosine_similarity_norm",
        "cot",
        "date_slice",
        "dict_merge",
        "distinct_map_keys",
        "ds_hll_accumulate",
        "ds_hll_combine",
        "ds_hll_count_distinct",
        "ds_hll_count_distinct_merge",
        "ds_hll_count_distinct_state",
        "ds_hll_count_distinct_union",
        "ds_hll_estimate",
        "ds_theta_count_distinct",
        "elt",
        "encode_fingerprint_sha256",
        "encode_row_id",
        "encode_sort_key",
        "field",
        "find_in_set",
        "from_days",
        "grouping_id",
        "hll_cardinality",
        "hll_hash",
        "hll_raw_agg",
        "hll_union",
        "hll_union_agg",
        "hour_from_unixtime",
        "makedate",
        "mann_whitney_u_test",
        "map_apply",
        "md5sum",
        "md5sum_numeric",
        "microseconds_add",
        "microseconds_sub",
        "money_format",
        "multi_distinct_avg",
        "multi_distinct_count",
        "multi_distinct_sum",
        "next_day",
        "null_or_empty",
        "octet_length",
        "ord",
        "percentile_approx_raw",
        "percentile_cont",
        "percentile_disc",
        "percentile_disc_lc",
        "percentile_empty",
        "percentile_hash",
        "percentile_union",
        "pmod",
        "previous_day",
        "sec_to_time",
        "session_number",
        "sm3",
        "space",
        "square",
        "strcmp",
        "sub_bitmap",
        "substring_index",
        "sum_map",
        "time_format",
        "time_slice",
        "time_to_sec",
        "to_bitmap",
        "to_date",
        "to_datetime_ntz",
        "to_days",
        "utc_time",
        "utc_timestamp",
        "xx_hash3_128",
        "xx_hash3_64",
        "yearweek",
    ] {
        for kind in [
            FunctionKind::Scalar,
            FunctionKind::Aggregate,
            FunctionKind::Window,
            FunctionKind::Table,
        ] {
            let expected = if kind == FunctionKind::Aggregate
                && matches!(
                    name,
                    "multi_distinct_count" | "multi_distinct_sum" | "multi_distinct_avg"
                ) {
                Some(FunctionVisibility::Hidden)
            } else {
                None
            };
            assert_eq!(
                catalog
                    .definition(name, kind)
                    .map(|entry| entry.visibility()),
                expected,
                "catalogue entry for {kind:?} {name}"
            );
        }
        let sql = format!("SELECT {name}(1)");
        let error = analyze(&sql).unwrap_err();
        let SqlCompileError::Analyze(error) = error else {
            panic!("expected analysis error for {sql}: {error:?}");
        };
        assert_eq!(
            error.kind(),
            AnalyzeErrorKind::UnknownFunction,
            "{sql}: {error}"
        );
    }

    analyze("SELECT sleep(0)").unwrap();
    let error = analyze("SELECT murmur_hash3_32('x')").unwrap_err();
    let SqlCompileError::Analyze(error) = error else {
        panic!("retired Murmur call must fail analysis: {error:?}");
    };
    assert_eq!(error.kind(), AnalyzeErrorKind::UnknownFunction);
}
