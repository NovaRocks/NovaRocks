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
fn product_catalogue_hides_internal_distinct_aggregates_and_admits_sleep() {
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
        "multi_distinct_count",
        "multi_distinct_sum",
        "multi_distinct_avg",
    ] {
        assert_eq!(
            catalog
                .definition(name, FunctionKind::Aggregate)
                .map(|entry| entry.visibility()),
            Some(FunctionVisibility::Hidden),
            "{name}"
        );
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
}
