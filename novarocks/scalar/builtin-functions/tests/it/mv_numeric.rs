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

use arrow_array::{
    Array, ArrayRef, BooleanArray, Decimal128Array, Float64Array, Int64Array, StructArray,
};
use arrow_schema::{DataType, Field};
use novarocks_builtin_functions::builtin_engine_function_catalog;
use novarocks_functions::testkit::CountingAllocator;
use novarocks_functions::testkit::checked_evaluation::CheckedScalar;
use novarocks_functions::testkit::output_contract::assert_aggregate;
use novarocks_functions::*;
use novarocks_scalar_types::{CallProofScope, CompilePhase, PureCompileControl};
use novarocks_scalar_types::{
    CompileControlError, DecimalOverflowPolicy, ExpressionUseId, RelationCallId,
    RelationEffectContext, SemanticParameters,
};
use std::sync::Arc;
use std::{num::NonZeroUsize, time::Duration};

struct Control;
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}
impl KernelEvaluationControl for Control {
    fn checkpoint(&self, _: u32) -> Result<(), KernelFailure> {
        Ok(())
    }
    fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
        panic!("MV numeric kernels never wait")
    }
}

fn sealed() -> PureEngineFunctionCatalog {
    let metadata = builtin_engine_function_catalog();
    let mut builder = EngineFunctionCatalogBuilder::new();
    let routes = [
        ("count", FunctionKind::Aggregate),
        ("sum", FunctionKind::Aggregate),
        ("avg", FunctionKind::Aggregate),
        ("bool_and", FunctionKind::Aggregate),
        ("bool_or", FunctionKind::Aggregate),
        ("min", FunctionKind::Aggregate),
        ("max", FunctionKind::Aggregate),
        ("approx_distinct", FunctionKind::Aggregate),
        ("__mv_trino_hll_build", FunctionKind::Aggregate),
        ("__mv_trino_hll_delta", FunctionKind::Aggregate),
        ("__mv_trino_hll_union", FunctionKind::Aggregate),
        ("__mv_trino_hll_append_apply", FunctionKind::Scalar),
        ("__mv_trino_hll_signed_apply", FunctionKind::Scalar),
        ("__mv_trino_hll_require_binary", FunctionKind::Scalar),
        ("__mv_trino_hll_finish", FunctionKind::Scalar),
        ("__mv_count_state", FunctionKind::Aggregate),
        ("__mv_sum_state", FunctionKind::Aggregate),
        ("__mv_sum_finish", FunctionKind::Scalar),
        ("__mv_sum_delta", FunctionKind::Aggregate),
        ("__mv_sum_apply", FunctionKind::Scalar),
        ("__mv_group_count_apply", FunctionKind::Scalar),
        ("__mv_count_apply", FunctionKind::Scalar),
        ("__mv_distinct_repair_receipt", FunctionKind::Scalar),
        ("__mv_repair_rows_receipt", FunctionKind::Scalar),
        ("__mv_min_state", FunctionKind::Aggregate),
        ("__mv_max_state", FunctionKind::Aggregate),
        ("__mv_avg_decimal_state", FunctionKind::Aggregate),
        ("__mv_avg_decimal_finish", FunctionKind::Scalar),
        ("__mv_avg_decimal_delta", FunctionKind::Aggregate),
        ("__mv_avg_decimal_apply", FunctionKind::Scalar),
        ("__mv_avg_bigint_prove", FunctionKind::Scalar),
        ("__mv_bool_and_state", FunctionKind::Aggregate),
        ("__mv_bool_or_state", FunctionKind::Aggregate),
        ("__mv_bool_and_finish", FunctionKind::Scalar),
        ("__mv_bool_or_finish", FunctionKind::Scalar),
        ("__mv_bool_apply", FunctionKind::Scalar),
    ];
    let mut ids = Vec::new();
    for (name, kind) in routes {
        let definition = metadata.definition(name, kind).unwrap();
        ids.push(
            definition
                .binding_declaration()
                .unwrap()
                .function_id()
                .clone(),
        );
        builder.register(definition.clone()).unwrap();
    }
    builder
        .seal_checked_pure(
            metadata
                .checked_pure_installations()
                .filter(|entry| ids.contains(&entry.identity().function)),
        )
        .unwrap()
}

fn value(ty: DataType, nullable: bool) -> FunctionArgument {
    FunctionArgument::Value {
        value_type: FunctionValueType::new(ty, nullable),
        constant: None,
    }
}

fn request(arguments: &[FunctionArgument]) -> FunctionBindingRequest<'_> {
    FunctionBindingRequest {
        arguments,
        logical_argument_count: arguments.len(),
        expected_result_type: None,
    }
}

fn build_aggregate(
    catalog: &PureEngineFunctionCatalog,
    kind: MvNumericKernel,
    arguments: &[FunctionArgument],
    phase: AggregateKernelPhase,
) -> PreparedAggregateHandle {
    let bound = kind
        .bind(catalog.metadata(), request(arguments), &Control)
        .unwrap();
    prepare_aggregate(catalog, bound, arguments, phase)
}

fn prepare_aggregate(
    catalog: &PureEngineFunctionCatalog,
    bound: ResolvedFunctionBinding,
    arguments: &[FunctionArgument],
    phase: AggregateKernelPhase,
) -> PreparedAggregateHandle {
    let request = request(arguments);
    let selected = Arc::new(bound.selected);
    let context = RelationEffectContext::call(RelationCallId::new(91));
    let uses = (0..arguments.len())
        .map(|ordinal| Some(ExpressionUseId::new(ordinal as u32 + 1)))
        .collect::<Vec<_>>();
    let state_input_type = (!phase.consumes_logical_arguments()).then(|| {
        selected
            .aggregate
            .as_ref()
            .unwrap()
            .intermediate_type
            .clone()
    });
    let argument_uses = match &state_input_type {
        Some(state_type) => CallArgumentUses::AggregateMerge {
            phase,
            state_context: novarocks_scalar_types::ExpressionEffectContext {
                use_id: ExpressionUseId::new(111),
                region: novarocks_scalar_types::EvaluationRegionId::new(0),
                demand: novarocks_scalar_types::EvaluationDemand::Value,
            }
            .into(),
            state_input_type: state_type,
        },
        None => CallArgumentUses::SelectedChannels(&uses),
    };
    let specialized = catalog
        .prepare_fresh(
            CallEffectInput {
                function_id: &bound.function_id,
                kind: bound.kind,
                selected: &selected,
                request,
                argument_uses,
                context: context.into(),
                parameters: &SemanticParameters::try_new([]).unwrap(),
                environment: &[],
                decimal_overflow_policy: DecimalOverflowPolicy::ReportError,
                proof_scope: CallProofScope::Relation(context.identity),
            },
            selected.clone(),
            PureCallPreparation::Aggregate {
                arguments: ScopedRelationalEffects::pure_value(context),
                options: AggregatePreparationOptions {
                    phase,
                    distinct: false,
                    order_keys: Arc::from([]),
                    state_input_type: state_input_type.clone(),
                    state_interpretation: None,
                },
            },
            &Control,
        )
        .unwrap();
    let PreparedPureKernel::Aggregate(handle) = specialized.prepared() else {
        panic!("the sealed MV route must prepare an aggregate");
    };
    handle.clone()
}

fn run_build(handle: &PreparedAggregateHandle, values: &[ArrayRef], rows: usize) -> ArrayRef {
    build_state(handle, values, rows)
        .emit_evaluation(&[0], 1, &Control)
        .inspect(|out| assert_aggregate(handle.contract(), out))
        .unwrap()
}

fn build_state(
    handle: &PreparedAggregateHandle,
    values: &[ArrayRef],
    rows: usize,
) -> AggregateStateColumn {
    let mut states = AggregateStateColumn::try_new(
        handle.clone(),
        Arc::new(CountingAllocator::new(usize::MAX)),
        NonZeroUsize::MIN,
    )
    .unwrap();
    states.push(&Control).unwrap();
    let args = values
        .iter()
        .map(EvaluatedArgument::Column)
        .collect::<Vec<_>>();
    let selected = SelectedAggregateUpdateInput::try_new(
        handle.contract(),
        Selection::all(rows),
        &args,
        &[],
        &Control,
    )
    .unwrap();
    states
        .prepare_update_batch(&vec![0; rows], selected, &Control)
        .unwrap()
        .run(&Control)
        .unwrap();
    states
}

fn run_merge(handle: &PreparedAggregateHandle, partial: &ArrayRef) -> ArrayRef {
    try_run_merge(handle, partial).unwrap()
}

fn try_run_merge(
    handle: &PreparedAggregateHandle,
    partial: &ArrayRef,
) -> Result<ArrayRef, EvaluationFailure> {
    let mut states = AggregateStateColumn::try_new(
        handle.clone(),
        Arc::new(CountingAllocator::new(usize::MAX)),
        NonZeroUsize::MIN,
    )
    .unwrap();
    states.push(&Control).unwrap();
    let selected = SelectedAggregateMergeInput::try_new(
        handle.contract(),
        Selection::all(partial.len()),
        EvaluatedArgument::Column(partial),
        &Control,
    )
    .unwrap();
    states
        .prepare_merge_batch(&vec![0; partial.len()], selected, &Control)
        .unwrap()
        .run(&Control)
        .unwrap();
    states
        .emit_evaluation(&[0], 1, &Control)
        .inspect(|out| assert_aggregate(handle.contract(), out))
}

#[test]
fn mv_numeric_hidden_checked_bindings_keep_count_rows_and_count_values() {
    let catalog = sealed();
    let column = value(DataType::Int64, true);
    assert_eq!(
        catalog.metadata().resolve_bound_user(
            "__mv_count_state",
            FunctionKind::Aggregate,
            request(&[]),
            &Control
        ),
        Err(FunctionBindingError::HiddenFunction)
    );
    assert!(
        catalog
            .public_function_overloads()
            .all(|overload| !overload.name.starts_with("__mv_"))
    );

    let count_star = build_aggregate(
        &catalog,
        MvNumericKernel::CountState,
        &[],
        AggregateKernelPhase::Single,
    );
    let count_value = build_aggregate(
        &catalog,
        MvNumericKernel::CountState,
        &[column],
        AggregateKernelPhase::Single,
    );
    let count_input = Arc::new(Int64Array::from(vec![Some(8), None, Some(2)])) as ArrayRef;
    for (output, expected) in [
        (run_build(&count_star, &[], 0), 0),
        (run_build(&count_star, &[], 3), 3),
        (run_build(&count_value, &[count_input], 3), 2),
    ] {
        let row = output.as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(
            row.column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            expected
        );
    }

    let required = [value(DataType::Int64, false)];
    let stage = |phase| build_aggregate(&catalog, MvNumericKernel::CountState, &required, phase);
    let input = Arc::new(Int64Array::from(vec![8, 2])) as ArrayRef;
    let state = run_build(&stage(AggregateKernelPhase::Partial), &[input], 2);
    run_merge(&stage(AggregateKernelPhase::Final), &state);
}

#[test]
fn mv_numeric_positive_exchange_keeps_ordinary_overflow_out_of_the_durable_state() {
    let catalog = sealed();
    let arguments = [value(DataType::Decimal128(38, 2), true)];
    let partial = build_aggregate(
        &catalog,
        MvNumericKernel::SumState,
        &arguments,
        AggregateKernelPhase::Partial,
    );
    let final_stage = build_aggregate(
        &catalog,
        MvNumericKernel::SumState,
        &arguments,
        AggregateKernelPhase::Final,
    );
    let max = 99_999_999_999_999_999_999_999_999_999_999_999_999_i128;
    let input = Arc::new(
        Decimal128Array::from(vec![Some(max), Some(max), None])
            .with_precision_and_scale(38, 2)
            .unwrap(),
    ) as ArrayRef;
    let partial_row = run_build(&partial, &[input], 3);
    let partial = partial_row.as_any().downcast_ref::<StructArray>().unwrap();
    assert_eq!(partial.num_columns(), 3);
    let durable = run_merge(&final_stage, &partial_row);
    let durable = durable.as_any().downcast_ref::<StructArray>().unwrap();
    assert_eq!(durable.num_columns(), 2);
    let encoded = durable
        .column(0)
        .as_any()
        .downcast_ref::<arrow_array::FixedSizeBinaryArray>()
        .unwrap();
    let wide = arrow_buffer::i256::from_be_bytes(encoded.value(0).try_into().unwrap());
    assert_eq!(
        wide,
        arrow_buffer::i256::from_i128(max) * arrow_buffer::i256::from_i128(2)
    );
    assert_eq!(
        durable
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        2
    );
}

fn finish_sum(
    catalog: &PureEngineFunctionCatalog,
    original: DataType,
    policy: DecimalOverflowPolicy,
    lanes: &[ArrayRef],
) -> Result<ArrayRef, KernelFailure> {
    let arguments = [
        value(lanes[0].data_type().clone(), false),
        value(DataType::Int64, false),
        value(DataType::Int64, false),
        value(original, true),
    ];
    run_scalar(
        catalog,
        MvNumericKernel::SumFinalize,
        &arguments,
        policy,
        lanes,
    )
}

fn run_scalar(
    catalog: &PureEngineFunctionCatalog,
    route: MvNumericKernel,
    arguments: &[FunctionArgument],
    policy: DecimalOverflowPolicy,
    lanes: &[ArrayRef],
) -> Result<ArrayRef, KernelFailure> {
    let selected = route
        .bind(catalog.metadata(), request(arguments), &Control)
        .unwrap();
    run_scalar_bound(catalog, selected, arguments, policy, lanes)
}

fn run_scalar_bound(
    catalog: &PureEngineFunctionCatalog,
    selected: ResolvedFunctionBinding,
    arguments: &[FunctionArgument],
    policy: DecimalOverflowPolicy,
    lanes: &[ArrayRef],
) -> Result<ArrayRef, KernelFailure> {
    use novarocks_scalar_types::{EvaluationDemand, EvaluationRegionId, ExpressionEffectContext};
    let request = request(arguments);
    let layout = Arc::new(selected.selected);
    let context = ExpressionEffectContext {
        use_id: ExpressionUseId::new(9),
        region: EvaluationRegionId::new(0),
        demand: EvaluationDemand::Value,
    };
    let uses = (1..=arguments.len())
        .map(|id| Some(ExpressionUseId::new(id as u32)))
        .collect::<Vec<_>>();
    let input = CallEffectInput {
        function_id: &selected.function_id,
        kind: selected.kind,
        selected: &layout,
        request,
        argument_uses: CallArgumentUses::SelectedChannels(&uses),
        context: context.into(),
        parameters: &SemanticParameters::try_new([]).unwrap(),
        environment: &[],
        decimal_overflow_policy: policy,
        proof_scope: CallProofScope::Unconditional,
    };
    evaluate_maintenance_scalar(catalog, input, layout.clone(), context, lanes)
}

pub(super) fn evaluate_maintenance_scalar(
    catalog: &PureEngineFunctionCatalog,
    input: CallEffectInput<'_>,
    layout: Arc<FunctionBindingSelection>,
    context: novarocks_scalar_types::ExpressionEffectContext,
    lanes: &[ArrayRef],
) -> Result<ArrayRef, KernelFailure> {
    use novarocks_functions::testkit::{EvaluationRecorder, Injection};
    let options = PureCallPreparation::Scalar {
        arguments: ScopedExpressionEffects::pure_value(context),
    };
    let fresh = catalog
        .prepare_fresh(input, layout.clone(), options.clone(), &Control)
        .unwrap();
    let frozen = catalog
        .prepare_frozen(
            input,
            layout.clone(),
            fresh.call_contract().effects(),
            options,
            &Control,
        )
        .unwrap();
    let values = lanes
        .iter()
        .map(EvaluatedArgument::Column)
        .collect::<Vec<_>>();
    let [first, replay] = [fresh, frozen].map(|call| {
        let PreparedPureKernel::Scalar(kernel) = call.into_prepared() else {
            panic!("expected a prepared maintenance scalar");
        };
        assert!(kernel.requires_opaque_allocation_host());
        assert!(kernel.invocation_resource_profile().is_none());
        assert!(!kernel.permits_selected_row_reuse());
        assert!((0..lanes.len()).all(|index| kernel.supports_scalar_broadcast(index)));
        assert!(!kernel.supports_scalar_broadcast(lanes.len()));
        assert!(matches!(
            ScalarEvaluationInstance::instantiate(kernel.clone()),
            Err(KernelFailure::InvalidProgram(_))
        ));
        let denied = Arc::new(CountingAllocator::new(0));
        assert!(matches!(
            ScalarEvaluationInstance::instantiate_with_allocator(
                kernel.clone(),
                Some(denied.clone())
            ),
            Err(KernelFailure::ResourceExhausted)
        ));
        assert_eq!(denied.outstanding(), 0);
        let host = Arc::new(CountingAllocator::new(usize::MAX));
        let run = |control: &dyn KernelEvaluationControl| {
            let mut instance = ScalarEvaluationInstance::instantiate_with_allocator(
                kernel.clone(),
                Some(host.clone()),
            )
            .unwrap();
            assert!(instance.retained_bytes().unwrap() <= instance.retained_upper_bound());
            let result = instance
                .evaluate_checked(Selection::all(1), &values, control)
                .map(|output| output.values().clone());
            assert!(instance.retained_bytes().unwrap() <= instance.retained_upper_bound());
            drop(instance);
            assert_eq!(host.outstanding(), 0);
            result
        };
        let cancelled = EvaluationRecorder::new(
            false,
            Some(Injection {
                position: 1,
                cause: KernelFailure::Cancelled,
            }),
        );
        assert!(matches!(run(&cancelled), Err(KernelFailure::Cancelled)));
        assert!(cancelled.snapshot().violation.is_none());
        let observed = EvaluationRecorder::new(false, None);
        let result = run(&observed);
        let trace = observed.snapshot();
        assert!(trace.violation.is_none());
        let transition = [
            MvSketchKernel::TrinoAppendApply,
            MvSketchKernel::TrinoSignedApply,
        ]
        .iter()
        .any(|route| route.function_id() == input.function_id.as_str());
        if transition && result.is_ok() {
            // The initial grant pays for the instance only. Building an HLL
            // must charge its own state against that same evaluation host.
            let inline = kernel.instance_inline_allocation_bytes();
            let (charged, refunded) = host.reservation_totals();
            assert_eq!(charged, refunded);
            assert!(charged > 2 * inline);
            let constrained = Arc::new(CountingAllocator::new(inline));
            let mut instance = ScalarEvaluationInstance::instantiate_with_allocator(
                kernel.clone(),
                Some(constrained.clone()),
            )
            .unwrap();
            assert!(matches!(
                instance.evaluate(Selection::all(1), &values, &Control),
                Err(KernelFailure::ResourceExhausted)
            ));
            drop(instance);
            assert_eq!(constrained.outstanding(), 0);

            let position = trace.injectable_positions().next_back().unwrap();
            assert!(position > 1);
            let late = EvaluationRecorder::new(
                false,
                Some(Injection {
                    position,
                    cause: KernelFailure::Cancelled,
                }),
            );
            assert!(matches!(run(&late), Err(KernelFailure::Cancelled)));
            assert!(
                late.snapshot()
                    .matches_prefix(trace.prefix_at(position).unwrap())
            );
            assert!(late.snapshot().violation.is_none());
        }
        result
    });
    use novarocks_failure_types::FailureProjection;
    let observe = |result: &Result<ArrayRef, KernelFailure>| {
        result
            .as_ref()
            .map(|a| a.to_data())
            .map_err(|error| error.failure_fact())
    };
    assert_eq!(observe(&first), observe(&replay));
    first
}

#[test]
fn mv_numeric_cold_finalizer_returns_empty_finite_and_original_overflow() {
    use novarocks_failure_types::FailureProjection;
    let catalog = sealed();
    let decimal = DataType::Decimal128(38, 2);
    let max = 99_999_999_999_999_999_999_999_999_999_999_999_999_i128;
    for (sum, count, group_rows, expected) in [
        (arrow_buffer::i256::ZERO, 0, 2, None),
        (arrow_buffer::i256::from_i128(-17), 1, 1, Some(-17)),
        (
            arrow_buffer::i256::from_i128(max) * arrow_buffer::i256::from_i128(2),
            2,
            2,
            None,
        ),
    ] {
        let binary =
            arrow_array::FixedSizeBinaryArray::try_from_iter([sum.to_be_bytes()].into_iter())
                .unwrap();
        let lanes = [
            Arc::new(binary) as ArrayRef,
            Arc::new(Int64Array::from(vec![count])) as ArrayRef,
            Arc::new(Int64Array::from(vec![group_rows])) as ArrayRef,
            Arc::new(
                Decimal128Array::from(vec![None])
                    .with_precision_and_scale(38, 2)
                    .unwrap(),
            ) as ArrayRef,
        ];
        let output = finish_sum(
            &catalog,
            decimal.clone(),
            DecimalOverflowPolicy::OutputNull,
            &lanes,
        )
        .unwrap();
        let output = output.as_any().downcast_ref::<Decimal128Array>().unwrap();
        assert_eq!((!output.is_null(0)).then(|| output.value(0)), expected);
        if sum > arrow_buffer::i256::from_i128(max) {
            let error = finish_sum(
                &catalog,
                decimal.clone(),
                DecimalOverflowPolicy::ReportError,
                &lanes,
            )
            .unwrap_err();
            assert_eq!(
                error.failure_fact(),
                DataFailureReason::NumericOutOfRange.failure_fact()
            );
        }
    }
}

fn single_count(count: Option<i64>) -> ArrayRef {
    Arc::new(Int64Array::from(vec![count]))
}

fn encoded_narrow(value: i128) -> ArrayRef {
    Arc::new(
        arrow_array::FixedSizeBinaryArray::try_from_iter([value.to_be_bytes()].into_iter())
            .unwrap(),
    )
}

#[test]
fn mv_numeric_exact_decimal_average_retains_scale_and_ordinary_rounding() {
    let catalog = sealed();
    let input_type = DataType::Decimal128(8, 2);
    let partial = build_aggregate(
        &catalog,
        MvNumericKernel::AvgDecimalState,
        &[value(input_type.clone(), true)],
        AggregateKernelPhase::Partial,
    );
    let finalize = build_aggregate(
        &catalog,
        MvNumericKernel::AvgDecimalState,
        &[value(input_type.clone(), true)],
        AggregateKernelPhase::Final,
    );
    let decimal = |values| {
        Arc::new(
            Decimal128Array::from(values)
                .with_precision_and_scale(8, 2)
                .unwrap(),
        ) as ArrayRef
    };
    let durable = run_merge(
        &finalize,
        &run_build(
            &partial,
            &[decimal(vec![Some(-1), None, Some(0), Some(0)])],
            4,
        ),
    );
    let durable = durable.as_any().downcast_ref::<StructArray>().unwrap();
    let lanes = [
        durable.column(0).clone(),
        durable.column(1).clone(),
        single_count(Some(4)),
        decimal(vec![None]),
    ];
    let output = run_scalar(
        &catalog,
        MvNumericKernel::AvgDecimalFinalize,
        &[
            value(DataType::FixedSizeBinary(32), false),
            value(DataType::Int64, false),
            value(DataType::Int64, false),
            value(input_type, true),
        ],
        DecimalOverflowPolicy::ReportError,
        &lanes,
    )
    .unwrap();
    assert_eq!(output.data_type(), &DataType::Decimal128(38, 8));
    assert_eq!(
        output
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap()
            .value(0),
        -333_333,
    );
    for unproved in [DataType::Int64, DataType::Decimal128(38, 2)] {
        assert!(matches!(
            MvNumericKernel::AvgDecimalState.bind(
                catalog.metadata(),
                request(&[value(unproved, true)]),
                &Control,
            ),
            Err(FunctionBindingError::NoMatchingOverload)
        ));
    }
}

#[test]
fn mv_numeric_conditional_decimal_average_proves_exact_complete_group_count() {
    use novarocks_failure_types::FailureProjection;
    use novarocks_functions::MV_DECIMAL_AVERAGE_REPRODUCIBILITY_UNPROVEN;

    let catalog = sealed();
    let original = value(DataType::Decimal128(20, 4), true);
    let partial = build_aggregate(
        &catalog,
        MvNumericKernel::AvgDecimalState,
        std::slice::from_ref(&original),
        AggregateKernelPhase::Partial,
    );
    let finalizer = build_aggregate(
        &catalog,
        MvNumericKernel::AvgDecimalState,
        std::slice::from_ref(&original),
        AggregateKernelPhase::Final,
    );
    let decimal = |values| {
        Arc::new(
            Decimal128Array::from(values)
                .with_precision_and_scale(20, 4)
                .unwrap(),
        ) as ArrayRef
    };
    let temporary = run_build(
        &partial,
        &[decimal(vec![Some(1_005_000), None, Some(2_000_000)])],
        3,
    );
    let durable = run_merge(&finalizer, &temporary);
    let durable = durable.as_any().downcast_ref::<StructArray>().unwrap();
    let finish_arguments = [
        value(DataType::FixedSizeBinary(32), false),
        value(DataType::Int64, false),
        value(DataType::Int64, false),
        original.clone(),
    ];
    let finish = |sum: ArrayRef, non_nulls: i64, rows: i64| {
        run_scalar(
            &catalog,
            MvNumericKernel::AvgDecimalFinalize,
            &finish_arguments,
            DecimalOverflowPolicy::ReportError,
            &[
                sum,
                single_count(Some(non_nulls)),
                single_count(Some(rows)),
                decimal(vec![None]),
            ],
        )
    };
    let result = finish(durable.column(0).clone(), 2, 3).unwrap();
    assert_eq!(result.data_type(), &DataType::Decimal128(38, 10));
    assert_eq!(
        result
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap()
            .value(0),
        1_502_500_000_000,
    );

    // An encoded zero sum alone cannot establish reproducibility. Use full
    // merge and cold-finish paths to exercise the exact cardinality boundary.
    let max_count = i64::try_from(i128::MAX / (10_i128.pow(20) - 1) / 10_i128.pow(6)).unwrap();
    let zero = Arc::new(
        arrow_array::FixedSizeBinaryArray::try_from_iter([[0u8; 32]].into_iter()).unwrap(),
    ) as ArrayRef;
    let DataType::Struct(fields) = temporary.data_type() else {
        panic!("exact DECIMAL AVG has a ROW exchange state");
    };
    let exchange = |count| {
        Arc::new(StructArray::new(
            fields.clone(),
            vec![
                zero.clone(),
                single_count(Some(count)),
                single_count(Some(count)),
            ],
            None,
        )) as ArrayRef
    };
    run_merge(&finalizer, &exchange(max_count));
    finish(zero.clone(), max_count, max_count).unwrap();
    let refusal = try_run_merge(&finalizer, &exchange(max_count + 1)).unwrap_err();
    let EvaluationFailure::Kernel(refusal) = refusal else {
        panic!("the complete group bound is a typed kernel failure");
    };
    assert_eq!(
        refusal.failure_fact().reason(),
        MV_DECIMAL_AVERAGE_REPRODUCIBILITY_UNPROVEN
    );
    let refusal = finish(zero, max_count + 1, max_count + 1).unwrap_err();
    assert_eq!(
        refusal.failure_fact().reason(),
        MV_DECIMAL_AVERAGE_REPRODUCIBILITY_UNPROVEN
    );
    assert!(matches!(
        MvNumericKernel::AvgDecimalDelta.bind(
            catalog.metadata(),
            request(&[original, value(DataType::Int64, false)]),
            &Control,
        ),
        Err(FunctionBindingError::NoMatchingOverload),
    ));
}

#[test]
fn mv_numeric_decimal_average_applies_exact_signed_group_delta() {
    let catalog = sealed();
    let original = DataType::Decimal128(8, 2);
    let raw = value(original.clone(), true);
    let signed = [raw.clone(), value(DataType::Int64, false)];
    let partial = build_aggregate(
        &catalog,
        MvNumericKernel::AvgDecimalDelta,
        &signed,
        AggregateKernelPhase::Partial,
    );
    let final_stage = build_aggregate(
        &catalog,
        MvNumericKernel::AvgDecimalDelta,
        &signed,
        AggregateKernelPhase::Final,
    );
    let decimal = |values| {
        Arc::new(
            Decimal128Array::from(values)
                .with_precision_and_scale(8, 2)
                .unwrap(),
        ) as ArrayRef
    };
    let delta = run_merge(
        &final_stage,
        &run_build(
            &partial,
            &[
                decimal(vec![Some(-100), Some(-50)]),
                Arc::new(Int64Array::from(vec![-1, 1])) as ArrayRef,
            ],
            2,
        ),
    );
    let delta = delta.as_any().downcast_ref::<StructArray>().unwrap();
    let wide = |value| {
        Arc::new(
            arrow_array::FixedSizeBinaryArray::try_from_iter(
                [arrow_buffer::i256::from_i128(value).to_be_bytes()].into_iter(),
            )
            .unwrap(),
        ) as ArrayRef
    };
    let lanes = [
        wide(-200),
        single_count(Some(2)),
        single_count(Some(2)),
        delta.column(0).clone(),
        delta.column(1).clone(),
        delta.column(2).clone(),
        single_count(Some(2)),
        decimal(vec![None]),
    ];
    let next = run_scalar(
        &catalog,
        MvNumericKernel::AvgDecimalApply,
        &[
            value(DataType::FixedSizeBinary(32), true),
            value(DataType::Int64, true),
            value(DataType::Int64, true),
            value(DataType::FixedSizeBinary(32), false),
            value(DataType::Int64, false),
            value(DataType::Int64, false),
            value(DataType::Int64, false),
            raw.clone(),
        ],
        DecimalOverflowPolicy::ReportError,
        &lanes,
    )
    .unwrap();
    let next = next.as_any().downcast_ref::<StructArray>().unwrap();
    let output = run_scalar(
        &catalog,
        MvNumericKernel::AvgDecimalFinalize,
        &[
            value(DataType::FixedSizeBinary(32), false),
            value(DataType::Int64, false),
            value(DataType::Int64, false),
            raw,
        ],
        DecimalOverflowPolicy::ReportError,
        &[
            next.column(0).clone(),
            next.column(1).clone(),
            single_count(Some(2)),
            decimal(vec![None]),
        ],
    )
    .unwrap();
    assert_eq!(
        output
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap()
            .value(0),
        -75_000_000
    );
}

#[test]
fn mv_numeric_boolean_state_preserves_nulls_and_both_witness_counts() {
    use novarocks_failure_types::FailureProjection;
    let catalog = sealed();
    let argument = value(DataType::Boolean, true);
    for (builder, finalize, expected) in [
        (
            MvNumericKernel::BoolAndState,
            MvNumericKernel::BoolAndFinalize,
            false,
        ),
        (
            MvNumericKernel::BoolOrState,
            MvNumericKernel::BoolOrFinalize,
            true,
        ),
    ] {
        let partial = build_aggregate(
            &catalog,
            builder,
            std::slice::from_ref(&argument),
            AggregateKernelPhase::Partial,
        );
        let final_stage = build_aggregate(
            &catalog,
            builder,
            std::slice::from_ref(&argument),
            AggregateKernelPhase::Final,
        );
        for (input, expected) in [
            (
                vec![Some(true), None, Some(false), Some(true)],
                Some(expected),
            ),
            (vec![None], None),
        ] {
            let rows = input.len();
            let input = Arc::new(BooleanArray::from(input)) as ArrayRef;
            let durable = run_merge(&final_stage, &run_build(&partial, &[input], rows));
            let durable = durable.as_any().downcast_ref::<StructArray>().unwrap();
            let mut lanes = [
                durable.column(0).clone(),
                durable.column(1).clone(),
                single_count(Some(rows as i64)),
                Arc::new(BooleanArray::from(vec![None])) as ArrayRef,
            ];
            let args = [
                value(DataType::Int64, false),
                value(DataType::Int64, false),
                value(DataType::Int64, false),
                argument.clone(),
            ];
            let output = run_scalar(
                &catalog,
                finalize,
                &args,
                DecimalOverflowPolicy::ReportError,
                &lanes,
            )
            .unwrap();
            let output = output.as_any().downcast_ref::<BooleanArray>().unwrap();
            assert_eq!((!output.is_null(0)).then(|| output.value(0)), expected);
            if expected.is_some() {
                assert_eq!(
                    durable
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .value(0),
                    2
                );
                assert_eq!(
                    durable
                        .column(1)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .value(0),
                    1
                );
                lanes[2] = single_count(Some(2));
                assert_eq!(
                    run_scalar(
                        &catalog,
                        finalize,
                        &args,
                        DecimalOverflowPolicy::ReportError,
                        &lanes
                    )
                    .unwrap_err()
                    .failure_fact()
                    .reason(),
                    novarocks_functions::MV_AGGREGATE_STATE_INCONSISTENT,
                );
            }
        }
    }
}

#[test]
fn mv_numeric_signed_sum_preserves_retraction_evidence_across_exchange() {
    use novarocks_failure_types::FailureProjection;
    let catalog = sealed();
    let args = [value(DataType::Int64, true), value(DataType::Int64, false)];
    let partial = build_aggregate(
        &catalog,
        MvNumericKernel::SumDelta,
        &args,
        AggregateKernelPhase::Partial,
    );
    let final_stage = build_aggregate(
        &catalog,
        MvNumericKernel::SumDelta,
        &args,
        AggregateKernelPhase::Final,
    );
    let values = [
        Arc::new(Int64Array::from(vec![Some(10), Some(5), None])) as ArrayRef,
        Arc::new(Int64Array::from(vec![2, -2, 5])) as ArrayRef,
    ];
    let partial = run_build(&partial, &values, 3);
    let delta = run_merge(&final_stage, &partial);
    let delta = delta.as_any().downcast_ref::<StructArray>().unwrap();
    let lanes = [
        value(DataType::FixedSizeBinary(16), true),
        value(DataType::Int64, true),
        value(DataType::Int64, true),
        value(DataType::FixedSizeBinary(16), false),
        value(DataType::Int64, false),
        value(DataType::Int64, false),
        value(DataType::Int64, false),
        value(DataType::Int64, true),
    ];
    let apply = |old_count| {
        let inputs = [
            encoded_narrow(10),
            single_count(Some(old_count)),
            single_count(Some(old_count)),
            delta.column(0).clone(),
            delta.column(1).clone(),
            delta.column(2).clone(),
            single_count(Some(old_count)),
            single_count(None),
        ];
        run_scalar(
            &catalog,
            MvNumericKernel::SumApply,
            &lanes,
            DecimalOverflowPolicy::ReportError,
            &inputs,
        )
    };
    let inconsistent = apply(1).unwrap_err();
    assert_eq!(
        inconsistent.failure_fact().reason(),
        MV_AGGREGATE_STATE_INCONSISTENT
    );
    let applied = apply(2).unwrap();
    let final_row = applied.as_any().downcast_ref::<StructArray>().unwrap();
    let sum = final_row
        .column(0)
        .as_any()
        .downcast_ref::<arrow_array::FixedSizeBinaryArray>()
        .unwrap();
    assert_eq!(i128::from_be_bytes(sum.value(0).try_into().unwrap()), 20);
    assert_eq!(
        final_row
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        2
    );
}

#[test]
fn mv_extrema_complete_builder_keeps_ordinary_fixed_witness_counts_across_partials() {
    let catalog = sealed();
    let args = [value(DataType::Int64, true)];
    let owner = MvExtremumKernel::MinState;
    let bound = owner
        .bind(catalog.metadata(), request(&args), &Control)
        .unwrap();
    let partial = prepare_aggregate(
        &catalog,
        bound.clone(),
        &args,
        AggregateKernelPhase::Partial,
    );
    let final_stage = prepare_aggregate(&catalog, bound, &args, AggregateKernelPhase::Final);
    let values = Arc::new(Int64Array::from(vec![Some(5), None, Some(5), Some(9)])) as ArrayRef;
    let first = run_build(&partial, &[values], 4);
    let values = Arc::new(Int64Array::from(vec![Some(5), Some(11), None])) as ArrayRef;
    let second = run_build(&partial, &[values], 3);
    let combined = arrow_select::concat::concat(&[first.as_ref(), second.as_ref()]).unwrap();
    let output = run_merge(&final_stage, &combined);
    let row = output.as_any().downcast_ref::<StructArray>().unwrap();
    for (column, expected) in row.columns().iter().zip([5, 3, 5]) {
        assert_eq!(
            column
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            expected
        );
    }

    let required = [value(DataType::Int64, false)];
    for owner in [MvExtremumKernel::MinState, MvExtremumKernel::MaxState] {
        let bound = owner
            .bind(catalog.metadata(), request(&required), &Control)
            .unwrap();
        let stage = |phase| prepare_aggregate(&catalog, bound.clone(), &required, phase);
        let input = Arc::new(Int64Array::from(vec![5, 9])) as ArrayRef;
        let state = run_build(&stage(AggregateKernelPhase::Partial), &[input], 2);
        run_merge(&stage(AggregateKernelPhase::Final), &state);
    }

    let conditional = [value(DataType::Float32, true)];
    assert_eq!(
        owner.bind(catalog.metadata(), request(&conditional), &Control),
        Err(FunctionBindingError::NoMatchingOverload)
    );
}

#[test]
fn mv_extrema_complete_builder_keeps_byte_view_witness_and_empty_shape() {
    use arrow_array::StringViewArray;
    let catalog = sealed();
    let args = [value(DataType::Utf8View, true)];
    let bound = MvExtremumKernel::MaxState
        .bind(catalog.metadata(), request(&args), &Control)
        .unwrap();
    let handle = prepare_aggregate(&catalog, bound, &args, AggregateKernelPhase::Single);
    let high = "value whose bytes are retained beyond an inline Arrow view";
    let values = Arc::new(StringViewArray::from(vec![
        Some(high),
        None,
        Some("a"),
        Some(high),
    ])) as ArrayRef;
    let states = build_state(&handle, &[values], 4);
    assert!(
        states.group_state_bytes(0).unwrap() >= (handle.state_layout().size() + high.len()) as u128
    );
    let output = states
        .emit_evaluation(&[0], 1, &Control)
        .inspect(|out| assert_aggregate(handle.contract(), out))
        .unwrap();
    let row = output.as_any().downcast_ref::<StructArray>().unwrap();
    assert_eq!(
        row.column(0)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap()
            .value(0),
        high
    );
    for (column, expected) in row.columns()[1..].iter().zip([2, 3]) {
        assert_eq!(
            column
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            expected
        );
    }

    let empty = Arc::new(StringViewArray::from(Vec::<Option<&str>>::new())) as ArrayRef;
    let output = run_build(&handle, &[empty], 0);
    let row = output.as_any().downcast_ref::<StructArray>().unwrap();
    assert!(row.column(0).is_null(0));
    for column in &row.columns()[1..] {
        assert_eq!(
            column
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            0
        );
    }
}

#[test]
fn mv_trino_hll_selected_state_matches_ordinary_across_exchange_and_cold_finalize() {
    use arrow_array::{BinaryViewArray, new_null_array};
    let catalog = sealed();
    let policy = DecimalOverflowPolicy::ReportError;
    let arguments = [value(DataType::Int64, true)];
    let ordinary = catalog
        .metadata()
        .resolve_bound_user(
            "approx_distinct",
            FunctionKind::Aggregate,
            request(&arguments),
            &Control,
        )
        .unwrap();
    let maintenance =
        AggregateMaintenanceContract::for_binding(&ordinary, false, policy, None).unwrap();
    assert_eq!(
        maintenance.components()[0].value_type,
        FunctionValueType::new(DataType::BinaryView, false)
    );
    let ordinary_partial = prepare_aggregate(
        &catalog,
        ordinary.clone(),
        &arguments,
        AggregateKernelPhase::Partial,
    );
    let ordinary = prepare_aggregate(&catalog, ordinary, &arguments, AggregateKernelPhase::Single);
    let select = |kernel: MvSketchKernel, args: &[FunctionArgument]| {
        kernel
            .bind(
                catalog.metadata(),
                &maintenance,
                request(args),
                policy,
                &Control,
            )
            .unwrap()
    };
    let builder = |phase| {
        prepare_aggregate(
            &catalog,
            select(MvSketchKernel::TrinoBuild, &arguments),
            &arguments,
            phase,
        )
    };
    let single = builder(AggregateKernelPhase::Single);
    let partial = builder(AggregateKernelPhase::Partial);
    let final_stage = builder(AggregateKernelPhase::Final);
    let read_args = [
        value(DataType::BinaryView, false),
        value(DataType::Int64, true),
    ];
    let union = prepare_aggregate(
        &catalog,
        select(MvSketchKernel::TrinoUnion, &read_args),
        &read_args,
        AggregateKernelPhase::Single,
    );
    let union_partial = prepare_aggregate(
        &catalog,
        select(MvSketchKernel::TrinoUnion, &read_args),
        &read_args,
        AggregateKernelPhase::Partial,
    );
    let input = Arc::new(Int64Array::from_iter(
        [None].into_iter().chain((1..=8192).map(Some)),
    )) as ArrayRef;
    let empty = build_state(&single, &[input.slice(0, 0)], 0);
    let full = build_state(&single, std::slice::from_ref(&input), input.len());
    assert!(full.group_state_bytes(0).unwrap() > empty.group_state_bytes(0).unwrap());
    for (offset, size) in [(0, 0), (0, 1), (0, 4096), (4096, 4097)] {
        let slice = input.slice(offset, size);
        let expected = run_build(&ordinary, std::slice::from_ref(&slice), size);
        let single_payload = run_build(&single, std::slice::from_ref(&slice), size);
        let original_payload = run_build(&ordinary_partial, std::slice::from_ref(&slice), size);
        let split = size.min(32);
        let left = run_build(&partial, &[slice.slice(0, split)], split);
        let right = run_build(&partial, &[slice.slice(split, size - split)], size - split);
        let pair = Arc::new(BinaryViewArray::from(vec![
            left.as_any()
                .downcast_ref::<BinaryViewArray>()
                .unwrap()
                .value(0),
            right
                .as_any()
                .downcast_ref::<BinaryViewArray>()
                .unwrap()
                .value(0),
        ])) as ArrayRef;
        let distributed = run_merge(&final_stage, &pair);
        run_build(
            &union_partial,
            &[pair.clone(), new_null_array(&DataType::Int64, 2)],
            2,
        );
        let united = run_build(&union, &[pair, new_null_array(&DataType::Int64, 2)], 2);
        let payload_of = |array: &ArrayRef| {
            array
                .as_any()
                .downcast_ref::<BinaryViewArray>()
                .unwrap()
                .value(0)
                .to_vec()
        };
        let original_bytes = original_payload
            .as_any()
            .downcast_ref::<arrow_array::BinaryArray>()
            .unwrap()
            .value(0);
        assert_eq!(payload_of(&single_payload), original_bytes);
        assert_eq!(payload_of(&distributed), original_bytes);
        assert_eq!(payload_of(&united), original_bytes);
        let finish = |payload| {
            run_scalar_bound(
                &catalog,
                select(MvSketchKernel::TrinoFinish, &read_args),
                &read_args,
                policy,
                &[payload, new_null_array(&DataType::Int64, 1)],
            )
        };
        let estimate = finish(distributed).unwrap();
        assert_eq!(
            estimate
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            expected
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
        );

        let mut wrong_precision = payload_of(&united);
        wrong_precision[3] = 10;
        let corrupt = Arc::new(BinaryViewArray::from(vec![wrong_precision.as_slice()])) as ArrayRef;
        assert!(finish(corrupt).is_err());
    }

    assert!(matches!(
        catalog.metadata().resolve_bound_user(
            MvSketchKernel::TrinoBuild.name(),
            FunctionKind::Aggregate,
            request(&arguments),
            &Control,
        ),
        Err(FunctionBindingError::HiddenFunction),
    ));
    let wrong_carrier = [value(DataType::Binary, false), value(DataType::Int64, true)];
    assert!(
        MvSketchKernel::TrinoFinish
            .bind(
                catalog.metadata(),
                &maintenance,
                request(&wrong_carrier),
                policy,
                &Control
            )
            .is_err()
    );
    let wrong_recipe = [
        value(DataType::BinaryView, false),
        value(DataType::Date32, true),
    ];
    assert!(
        MvSketchKernel::TrinoFinish
            .bind(
                catalog.metadata(),
                &maintenance,
                request(&wrong_recipe),
                policy,
                &Control,
            )
            .is_err()
    );
    let dynamic_accuracy = [
        value(DataType::Int64, true),
        value(DataType::Float64, false),
    ];
    assert!(
        MvSketchKernel::TrinoBuild
            .bind(
                catalog.metadata(),
                &maintenance,
                request(&dynamic_accuracy),
                policy,
                &Control,
            )
            .is_err()
    );
}

fn trino_hll_test_accuracy(accuracy: f64) -> (FunctionArgument, ArrayRef) {
    let accuracy_type = FunctionValueType::new(DataType::Float64, false);
    let accuracy_value = Arc::new(Float64Array::from(vec![accuracy])) as ArrayRef;
    let pool = ConstantPool::try_new(
        Arc::new(Field::new("accuracy", DataType::Float64, false)),
        accuracy_type.clone(),
        accuracy_value.to_data(),
        ConstantPolicy {
            max_rows: 1,
            max_array_nodes: 1,
            max_logical_elements: 1,
            max_retained_buffer_bytes: 1024,
            max_type_depth: 1,
            max_type_nodes: 1,
            max_dictionary_depth: 0,
            max_metadata_bytes: 1024,
            max_library_validation_work: 4 * 1024 * 1024,
            max_library_validation_bytes: 4 * 1024 * 1024,
        },
        CompilePhase::FunctionSpecialization,
        &Control,
    )
    .unwrap();
    let accuracy = FunctionArgument::Value {
        value_type: accuracy_type,
        constant: Some(pool.value(0).unwrap()),
    };
    (accuracy, accuracy_value)
}

#[test]
fn mv_trino_hll_selected_explicit_accuracy_checks_original_precision_on_cold_read() {
    use arrow_array::{BinaryViewArray, new_null_array};
    let catalog = sealed();
    let policy = DecimalOverflowPolicy::ReportError;
    let (accuracy, accuracy_value) = trino_hll_test_accuracy(0.1);
    let arguments = [value(DataType::Int64, true), accuracy.clone()];
    let ordinary = catalog
        .metadata()
        .resolve_bound_user(
            "approx_distinct",
            FunctionKind::Aggregate,
            request(&arguments),
            &Control,
        )
        .unwrap();
    let maintenance =
        AggregateMaintenanceContract::for_binding(&ordinary, false, policy, Some(&accuracy))
            .unwrap();
    let ordinary = prepare_aggregate(&catalog, ordinary, &arguments, AggregateKernelPhase::Single);
    let hidden = MvSketchKernel::TrinoBuild
        .bind(
            catalog.metadata(),
            &maintenance,
            request(&arguments),
            policy,
            &Control,
        )
        .unwrap();
    let build = prepare_aggregate(&catalog, hidden, &arguments, AggregateKernelPhase::Single);
    let observed: Vec<i64> = (0..512).collect();
    let input = Arc::new(Int64Array::from(observed.clone())) as ArrayRef;
    let repeated_accuracy = Arc::new(Float64Array::from(vec![0.1; observed.len()])) as ArrayRef;
    let source = [input, repeated_accuracy];
    let payload = run_build(&build, &source, observed.len());
    let expected = run_build(&ordinary, &source, observed.len());
    let bytes = payload
        .as_any()
        .downcast_ref::<BinaryViewArray>()
        .unwrap()
        .value(0);
    assert_eq!(&bytes[..5], &[b'N', b'H', 2, 7, 2]);
    let args = [
        value(DataType::BinaryView, false),
        value(DataType::Int64, true),
        accuracy,
    ];
    let finish = MvSketchKernel::TrinoFinish
        .bind(
            catalog.metadata(),
            &maintenance,
            request(&args),
            policy,
            &Control,
        )
        .unwrap();
    let actual = run_scalar_bound(
        &catalog,
        finish,
        &args,
        policy,
        &[payload, new_null_array(&DataType::Int64, 1), accuracy_value],
    )
    .unwrap();
    assert_eq!(
        actual
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        expected
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
    );
}

#[test]
fn mv_trino_hll_signed_delta_preserves_positive_bytes_and_flags_only_nonnull_retractions() {
    use arrow_array::BinaryViewArray;
    let catalog = sealed();
    let policy = DecimalOverflowPolicy::ReportError;
    let ordinary_args = [value(DataType::Int64, true)];
    let bound = catalog
        .metadata()
        .resolve_bound_user(
            "approx_distinct",
            FunctionKind::Aggregate,
            request(&ordinary_args),
            &Control,
        )
        .unwrap();
    let domain = AggregateMaintenanceContract::for_binding(&bound, false, policy, None).unwrap();
    let extent = domain
        .sketch_program(&Control)
        .unwrap()
        .maximum_trino_payload_bytes()
        .unwrap();
    assert!(extent > 1 << 11);
    let weighted = [value(DataType::Int64, true), value(DataType::Int64, false)];
    let delta = MvSketchKernel::TrinoDelta
        .bind(
            catalog.metadata(),
            &domain,
            request(&weighted),
            policy,
            &Control,
        )
        .unwrap();
    let partial = prepare_aggregate(
        &catalog,
        delta.clone(),
        &weighted,
        AggregateKernelPhase::Partial,
    );
    let final_stage = prepare_aggregate(&catalog, delta, &weighted, AggregateKernelPhase::Final);
    let values = |items| Arc::new(Int64Array::from(items)) as ArrayRef;
    let weights = |items: Vec<i64>| Arc::new(Int64Array::from(items)) as ArrayRef;
    let positive = run_build(
        &partial,
        &[
            values(vec![Some(5), Some(13), None]),
            weights(vec![2, 0, -1]),
        ],
        3,
    );
    let second = run_build(
        &partial,
        &[values(vec![Some(7), Some(-2)]), weights(vec![1, -1])],
        2,
    );
    let first = positive.as_any().downcast_ref::<StructArray>().unwrap();
    assert!(
        !first
            .column(1)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap()
            .value(0)
    );
    let partials = arrow_select::concat::concat(&[positive.as_ref(), second.as_ref()]).unwrap();
    let deltas = run_merge(&final_stage, &partials);
    let row = deltas.as_any().downcast_ref::<StructArray>().unwrap();
    assert!(
        row.column(1)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap()
            .value(0)
    );
    let actual = row
        .column(0)
        .as_any()
        .downcast_ref::<BinaryViewArray>()
        .unwrap()
        .value(0);
    assert!(actual.len() <= extent);

    let build = MvSketchKernel::TrinoBuild
        .bind(
            catalog.metadata(),
            &domain,
            request(&ordinary_args),
            policy,
            &Control,
        )
        .unwrap();
    let build = prepare_aggregate(
        &catalog,
        build,
        &ordinary_args,
        AggregateKernelPhase::Single,
    );
    let complete = run_build(&build, &[values(vec![Some(5), Some(7)])], 2);
    let expected = complete.as_any().downcast_ref::<BinaryViewArray>().unwrap();
    assert_eq!(actual, expected.value(0));
}

#[test]
fn mv_trino_hll_append_reuses_frozen_union_and_refuses_retractions() {
    use arrow_array::{BinaryViewArray, new_null_array};
    use std::error::Error;

    let catalog = sealed();
    let policy = DecimalOverflowPolicy::ReportError;
    let value_args = [value(DataType::Int64, true)];
    let ordinary = catalog
        .metadata()
        .resolve_bound_user(
            "approx_distinct",
            FunctionKind::Aggregate,
            request(&value_args),
            &Control,
        )
        .unwrap();
    let maintenance =
        AggregateMaintenanceContract::for_binding(&ordinary, false, policy, None).unwrap();
    let bind = |route: MvSketchKernel, args: &[FunctionArgument]| {
        route
            .bind(
                catalog.metadata(),
                &maintenance,
                request(args),
                policy,
                &Control,
            )
            .unwrap()
    };
    let build = prepare_aggregate(
        &catalog,
        bind(MvSketchKernel::TrinoBuild, &value_args),
        &value_args,
        AggregateKernelPhase::Single,
    );
    let delta_args = [value(DataType::Int64, true), value(DataType::Int64, false)];
    let delta = prepare_aggregate(
        &catalog,
        bind(MvSketchKernel::TrinoDelta, &delta_args),
        &delta_args,
        AggregateKernelPhase::Single,
    );
    let integers = |values: Vec<Option<i64>>| Arc::new(Int64Array::from(values)) as ArrayRef;
    let prior = integers((0..200).map(Some).collect());
    let inserted = integers((150..800).map(Some).collect());
    let old = run_build(&build, &[prior], 200);
    let positive = run_build(&delta, &[inserted, integers(vec![Some(1); 650])], 650);
    let expected = run_build(&build, &[integers((0..800).map(Some).collect())], 800);
    let append_args = [
        value(DataType::BinaryView, true),
        value(positive.data_type().clone(), false),
        value(DataType::Int64, true),
        value(DataType::Int64, false),
        value(DataType::Int64, true),
    ];
    let run = |old, receipt, rows, retracted| {
        run_scalar_bound(
            &catalog,
            bind(MvSketchKernel::TrinoAppendApply, &append_args),
            &append_args,
            policy,
            &[
                old,
                receipt,
                integers(vec![rows]),
                integers(vec![Some(retracted)]),
                new_null_array(&DataType::Int64, 1),
            ],
        )
    };
    let bytes = |array: &ArrayRef| {
        array
            .as_any()
            .downcast_ref::<BinaryViewArray>()
            .unwrap()
            .value(0)
            .to_vec()
    };
    let actual = run(old.clone(), positive.clone(), Some(200), 0).unwrap();
    assert_eq!(bytes(&actual), bytes(&expected));
    let fresh = run(
        new_null_array(&DataType::BinaryView, 1),
        positive.clone(),
        None,
        0,
    )
    .unwrap();
    assert_eq!(
        bytes(&fresh),
        bytes(
            positive
                .as_any()
                .downcast_ref::<StructArray>()
                .unwrap()
                .column(0)
        ),
    );
    assert!(run(old.clone(), positive.clone(), None, 0).is_err());
    assert!(
        run(
            new_null_array(&DataType::BinaryView, 1),
            positive.clone(),
            Some(200),
            0
        )
        .is_err()
    );
    let error = run(old.clone(), positive, Some(200), 1).unwrap_err();
    assert!(matches!(
        error
            .source()
            .and_then(Error::source)
            .and_then(|cause| cause.downcast_ref()),
        Some(AggregateStateInconsistency::UnexpectedSketchRetraction)
    ));

    let repair = run_build(
        &delta,
        &[integers(vec![Some(5)]), integers(vec![Some(-1)])],
        1,
    );
    let error = run(old, repair, Some(200), 0).unwrap_err();
    assert!(matches!(
        error
            .source()
            .and_then(Error::source)
            .and_then(|cause| cause.downcast_ref()),
        Some(AggregateStateInconsistency::UnexpectedSketchRetraction)
    ));
}

#[test]
fn mv_trino_hll_explicit_transitions_preserve_precision_and_check_runtime_accuracy() {
    use arrow_array::{BinaryViewArray, new_null_array};

    let catalog = sealed();
    let policy = DecimalOverflowPolicy::ReportError;
    let explicit = 0.01;
    let (accuracy, selected_accuracy) = trino_hll_test_accuracy(explicit);
    let (same_precision, foreign_accuracy) = trino_hll_test_accuracy(0.011);
    assert_eq!(
        novarocks_functions::approx_distinct_fixed_precision(2, Some(&accuracy)).unwrap(),
        novarocks_functions::approx_distinct_fixed_precision(2, Some(&same_precision)).unwrap(),
    );
    let inputs = [value(DataType::Int64, true), accuracy.clone()];
    let ordinary = catalog
        .metadata()
        .resolve_bound_user(
            "approx_distinct",
            FunctionKind::Aggregate,
            request(&inputs),
            &Control,
        )
        .unwrap();
    let domain =
        AggregateMaintenanceContract::for_binding(&ordinary, false, policy, Some(&accuracy))
            .unwrap();
    let bind = |route: MvSketchKernel, args: &[FunctionArgument]| {
        route
            .bind(catalog.metadata(), &domain, request(args), policy, &Control)
            .unwrap()
    };
    let prepare = |route, args: &[FunctionArgument]| {
        prepare_aggregate(
            &catalog,
            bind(route, args),
            args,
            AggregateKernelPhase::Single,
        )
    };
    let build = prepare(MvSketchKernel::TrinoBuild, &inputs);
    let delta_args = [
        inputs[0].clone(),
        accuracy.clone(),
        value(DataType::Int64, false),
    ];
    let delta = prepare(MvSketchKernel::TrinoDelta, &delta_args);
    let integers = |xs: Vec<i64>| Arc::new(Int64Array::from(xs)) as ArrayRef;
    let values = |xs: Vec<i64>| {
        let rows = xs.len();
        run_build(
            &build,
            &[
                integers(xs),
                Arc::new(Float64Array::from(vec![explicit; rows])),
            ],
            rows,
        )
    };
    let change = |original, sign| {
        run_build(
            &delta,
            &[
                integers(vec![original]),
                selected_accuracy.clone(),
                integers(vec![sign]),
            ],
            1,
        )
    };
    let row = |payload: ArrayRef, signing| {
        let mut args = vec![
            value(DataType::BinaryView, true),
            value(payload.data_type().clone(), false),
            value(DataType::Int64, true),
            value(DataType::Int64, false),
        ];
        if signing {
            args.push(value(DataType::Int64, false));
        }
        args.extend([value(DataType::Int64, true), accuracy.clone()]);
        args
    };
    let bytes = |array: &ArrayRef| {
        array
            .as_any()
            .downcast_ref::<BinaryViewArray>()
            .unwrap()
            .value(0)
            .to_vec()
    };
    let witness = new_null_array(&DataType::Int64, 1);
    let old = values(vec![1, 2]);
    let fresh = values(vec![1, 2, 3]);
    assert_eq!(bytes(&old)[3], 14);

    let positive = change(3, 1);
    let app_args = row(positive.clone(), false);
    let apply = |fixed| {
        run_scalar_bound(
            &catalog,
            bind(MvSketchKernel::TrinoAppendApply, &app_args),
            &app_args,
            policy,
            &[
                old.clone(),
                positive.clone(),
                integers(vec![2]),
                integers(vec![0]),
                witness.clone(),
                fixed,
            ],
        )
    };
    assert_eq!(
        bytes(&apply(selected_accuracy.clone()).unwrap()),
        bytes(&fresh)
    );
    assert!(apply(foreign_accuracy.clone()).is_err());

    let removed = change(1, -1);
    let signed_args = row(removed.clone(), true);
    let signed = |fixed| {
        run_scalar_bound(
            &catalog,
            bind(MvSketchKernel::TrinoSignedApply, &signed_args),
            &signed_args,
            policy,
            &[
                old.clone(),
                removed.clone(),
                integers(vec![2]),
                integers(vec![1]),
                integers(vec![1]),
                witness.clone(),
                fixed,
            ],
        )
    };
    let receipt = signed(selected_accuracy.clone()).unwrap();
    let lanes = receipt.as_any().downcast_ref::<StructArray>().unwrap();
    assert!(
        lanes
            .column(1)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap()
            .value(0)
    );
    assert_eq!(bytes(lanes.column(0))[3], 14);
    assert!(signed(foreign_accuracy.clone()).is_err());

    let output_args = [
        value(DataType::BinaryView, true),
        value(DataType::Int64, true),
        accuracy,
    ];
    let recomputed = values(vec![2]);
    let output = |fixed, payload| {
        run_scalar_bound(
            &catalog,
            bind(MvSketchKernel::TrinoRequireBinary, &output_args),
            &output_args,
            policy,
            &[payload, witness.clone(), fixed],
        )
    };
    assert_eq!(
        bytes(&output(selected_accuracy.clone(), recomputed.clone()).unwrap()),
        bytes(&recomputed)
    );
    assert!(output(foreign_accuracy, recomputed).is_err());
    let mut foreign_payload = bytes(&old);
    foreign_payload[3] = 11;
    assert!(
        output(
            selected_accuracy,
            Arc::new(BinaryViewArray::from(vec![foreign_payload.as_slice()]))
        )
        .is_err()
    );
}

#[test]
fn mv_trino_hll_signed_apply_checks_the_old_payload_before_authorizing_repair() {
    use arrow_array::{BinaryViewArray, new_null_array};
    let catalog = sealed();
    let policy = DecimalOverflowPolicy::ReportError;
    let value_args = [value(DataType::Int64, true)];
    let ordinary = catalog
        .metadata()
        .resolve_bound_user(
            "approx_distinct",
            FunctionKind::Aggregate,
            request(&value_args),
            &Control,
        )
        .unwrap();
    let contract =
        AggregateMaintenanceContract::for_binding(&ordinary, false, policy, None).unwrap();
    let select = |route: MvSketchKernel, args: &[FunctionArgument]| {
        route
            .bind(
                catalog.metadata(),
                &contract,
                request(args),
                policy,
                &Control,
            )
            .unwrap()
    };
    let build = prepare_aggregate(
        &catalog,
        select(MvSketchKernel::TrinoBuild, &value_args),
        &value_args,
        AggregateKernelPhase::Single,
    );
    let delta_args = [value(DataType::Int64, true), value(DataType::Int64, false)];
    let delta = prepare_aggregate(
        &catalog,
        select(MvSketchKernel::TrinoDelta, &delta_args),
        &delta_args,
        AggregateKernelPhase::Single,
    );
    let ints = |values: Vec<Option<i64>>| Arc::new(Int64Array::from(values)) as ArrayRef;
    let old = run_build(&build, &[ints(vec![Some(1), Some(2)])], 2);
    let empty = run_build(&build, &[ints(vec![None])], 1);
    let removed = run_build(&delta, &[ints(vec![Some(1)]), ints(vec![Some(-1)])], 1);
    let null_removed = run_build(&delta, &[ints(vec![None]), ints(vec![Some(-1)])], 1);
    let signed_args = [
        value(DataType::BinaryView, true),
        value(removed.data_type().clone(), false),
        value(DataType::Int64, true),
        value(DataType::Int64, false),
        value(DataType::Int64, false),
        value(DataType::Int64, true),
    ];
    let signed = |old, delta, prior_rows, removed_rows, next_rows| {
        run_scalar_bound(
            &catalog,
            select(MvSketchKernel::TrinoSignedApply, &signed_args),
            &signed_args,
            policy,
            &[
                old,
                delta,
                ints(vec![prior_rows]),
                ints(vec![Some(removed_rows)]),
                ints(vec![Some(next_rows)]),
                new_null_array(&DataType::Int64, 1),
            ],
        )
    };
    let assert_receipt = |receipt: ArrayRef, expected: bool| {
        let lanes = receipt.as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(
            lanes
                .column(1)
                .as_any()
                .downcast_ref::<BooleanArray>()
                .unwrap()
                .value(0),
            expected,
        );
        let bytes = lanes
            .column(0)
            .as_any()
            .downcast_ref::<BinaryViewArray>()
            .unwrap();
        assert_eq!(
            bytes.value(0),
            empty
                .as_any()
                .downcast_ref::<BinaryViewArray>()
                .unwrap()
                .value(0)
        );
    };
    assert_receipt(
        signed(old.clone(), removed.clone(), Some(2), 1, 1).unwrap(),
        true,
    );
    assert_receipt(
        signed(empty.clone(), null_removed.clone(), Some(1), 1, 0).unwrap(),
        false,
    );
    assert!(signed(old.clone(), null_removed, Some(2), 2, 0).is_err());
    assert!(signed(old.clone(), removed.clone(), Some(2), 3, 0).is_err());
    assert!(signed(old, removed.clone(), Some(2), 0, 2).is_err());
    assert!(
        signed(
            new_null_array(&DataType::BinaryView, 1),
            removed.clone(),
            None,
            1,
            0
        )
        .is_err()
    );
    let corrupt = Arc::new(BinaryViewArray::from(vec![b"broken".as_slice()])) as ArrayRef;
    assert!(signed(corrupt.clone(), removed, Some(2), 1, 1).is_err());

    let output_args = [
        value(DataType::BinaryView, true),
        value(DataType::Int64, true),
    ];
    let checked = |bytes| {
        run_scalar_bound(
            &catalog,
            select(MvSketchKernel::TrinoRequireBinary, &output_args),
            &output_args,
            policy,
            &[bytes, new_null_array(&DataType::Int64, 1)],
        )
    };
    assert!(checked(empty).is_ok());
    assert!(checked(corrupt).is_err());
    assert!(checked(new_null_array(&DataType::BinaryView, 1)).is_err());
}

#[test]
fn mv_sum_finish_declares_invocation_data_and_does_not_publish_a_prefix() {
    use novarocks_failure_types::FailureProjection;
    use novarocks_scalar_types::{
        EvaluationDemand, EvaluationRegionId, ExpressionEffectContext, ExpressionEffects,
        FunctionInstanceState, FunctionIntrinsicRowError, FunctionVolatility, ValueSchemaCreation,
        ValueTypeStorageLifetime,
    };
    let catalog = sealed();
    let arguments = [
        value(DataType::FixedSizeBinary(32), false),
        value(DataType::Int64, false),
        value(DataType::Int64, false),
        value(DataType::Decimal128(38, 2), true),
    ];
    let request = request(&arguments);
    let binding = MvNumericKernel::SumFinalize
        .bind(catalog.metadata(), request, &Control)
        .unwrap();
    let selected = Arc::new(binding.selected);
    let declared = catalog
        .installed_overload_observed(
            &binding.function_id,
            binding.kind,
            &selected.overload,
            &Control,
        )
        .unwrap()
        .static_scalar_effects_observed(&binding.function_id, &selected, &Control)
        .unwrap();
    let own = declared.own_effects;
    assert!(own.may_raise_invocation_data && own.may_raise_row_error);
    assert_eq!(own.value_stability, FunctionVolatility::Immutable);
    assert!(!own.has_instance_state);
    let context = ExpressionEffectContext {
        use_id: ExpressionUseId::new(9),
        region: EvaluationRegionId::new(0),
        demand: EvaluationDemand::Value,
    };
    let uses = [1, 2, 3, 4].map(|id| Some(ExpressionUseId::new(id)));
    let parameters = SemanticParameters::default();
    let max = 10_i128.pow(38) - 1;
    let big = arrow_buffer::i256::from_i128(max);
    let sums = arrow_array::FixedSizeBinaryArray::try_from_iter(
        [arrow_buffer::i256::from_i128(17), big + big]
            .map(|n| n.to_be_bytes())
            .into_iter(),
    )
    .unwrap();
    let lanes: [ArrayRef; 4] = [
        Arc::new(sums),
        Arc::new(Int64Array::from(vec![1, 2])),
        Arc::new(Int64Array::from(vec![1, 2])),
        Arc::new(
            Decimal128Array::from(vec![None, None])
                .with_precision_and_scale(38, 2)
                .unwrap(),
        ),
    ];
    let inputs = lanes.each_ref().map(EvaluatedArgument::Column);
    for policy in [
        DecimalOverflowPolicy::ReportError,
        DecimalOverflowPolicy::OutputNull,
    ] {
        let input = CallEffectInput {
            function_id: &binding.function_id,
            kind: binding.kind,
            selected: &selected,
            request,
            argument_uses: CallArgumentUses::SelectedChannels(&uses),
            context: context.into(),
            parameters: &parameters,
            environment: &[],
            decimal_overflow_policy: policy,
            proof_scope: CallProofScope::Unconditional,
        };
        let prepare = PureCallPreparation::Scalar {
            arguments: ScopedExpressionEffects::pure_value(context),
        };
        let fresh = catalog
            .prepare_fresh(input, selected.clone(), prepare.clone(), &Control)
            .unwrap();
        let claim = fresh.call_contract().effects();
        assert_eq!(claim.own_row_error, FunctionIntrinsicRowError::MayRaise);
        assert_eq!(claim.instance_state, FunctionInstanceState::None);
        let frozen = catalog
            .prepare_frozen(input, selected.clone(), claim, prepare.clone(), &Control)
            .unwrap();
        let mut permit = |_| Ok::<(), &'static str>(());
        let mut observe = |_| Ok(());
        let mut creator =
            ValueSchemaCreation::new(ValueTypeStorageLifetime::pure(), &mut permit, &mut observe);
        let created = catalog
            .prepare_frozen_with_creator_in(
                input,
                selected.clone(),
                claim,
                prepare,
                &mut creator,
                &Control,
            )
            .unwrap();
        let child = catalog
            .prepare_fresh(
                input,
                selected.clone(),
                PureCallPreparation::Scalar {
                    arguments: ScopedExpressionEffects::primitive(
                        context,
                        ExpressionEffects {
                            value_stability: FunctionVolatility::Volatile,
                            ..ExpressionEffects::PURE_VALUE
                        },
                    ),
                },
                &Control,
            )
            .unwrap()
            .effects()
            .for_use(context)
            .unwrap();
        assert!(child.may_raise_invocation_data);
        assert_eq!(child.value_stability, FunctionVolatility::Volatile);
        for call in [fresh, frozen, created] {
            assert!(Arc::ptr_eq(
                call.call_contract().selected_owner(),
                &selected
            ));
            assert_eq!(call.effects().for_use(context).unwrap(), own);
            let PreparedPureKernel::Scalar(kernel) = call.into_prepared() else {
                unreachable!()
            };
            assert!(kernel.invocation_resource_profile().is_none());
            assert!(kernel.instance_inline_allocation_bytes() > 0);
            assert!(!kernel.permits_selected_row_reuse());
            assert!((0..4).all(|i| kernel.supports_scalar_broadcast(i)));
            let host = Arc::new(CountingAllocator::new(usize::MAX));
            for selection in [Selection::try_sparse(2, &[0]).unwrap(), Selection::all(2)] {
                let mut instance = ScalarEvaluationInstance::instantiate_with_allocator(
                    kernel.clone(),
                    Some(host.clone()),
                )
                .unwrap();
                let output = instance.evaluate_checked(selection, &inputs, &Control);
                if selection.len() == 2 && policy == DecimalOverflowPolicy::ReportError {
                    assert_eq!(
                        output.unwrap_err().failure_fact(),
                        DataFailureReason::NumericOutOfRange.failure_fact()
                    );
                } else {
                    let output = output.unwrap();
                    assert!(output.errors().is_empty());
                    let values = output
                        .values()
                        .as_any()
                        .downcast_ref::<Decimal128Array>()
                        .unwrap();
                    assert_eq!(values.len(), selection.len());
                    assert_eq!(values.value(0), 17);
                    if selection.len() == 2 {
                        assert!(values.is_null(1));
                    }
                }
            }
            assert_eq!(host.outstanding(), 0);
        }
    }
}

#[test]
fn resealing_mv_definitions_with_raw_records_does_not_retain_checked_dependencies() {
    use novarocks_functions::testkit::{CallBinding, CallCase};
    let checked = sealed();
    let mut builder = EngineFunctionCatalogBuilder::new();
    for definition in checked.metadata().definitions() {
        builder.register(definition.clone()).unwrap();
    }
    let raw = builder
        .seal_pure(
            checked
                .metadata()
                .checked_pure_installations()
                .map(|entry| entry.identity().clone()),
        )
        .unwrap();
    let arguments = [
        value(DataType::FixedSizeBinary(32), false),
        value(DataType::Int64, false),
        value(DataType::Int64, false),
        value(DataType::Decimal128(38, 2), true),
    ];
    let id = FunctionId::try_new(MvNumericKernel::SumFinalize.function_id()).unwrap();
    let case = |catalog| {
        CallCase::scalar(
            "__mv_sum_finish",
            catalog,
            CallBinding::Trusted(&id),
            &arguments,
        )
    };
    let original = case(&checked);
    let selected = original.bind(&Control).unwrap();
    original.prepare_fresh(&selected, &Control).unwrap();
    let repeated = case(&raw);
    let selected_again = repeated.bind(&Control).unwrap();
    assert_eq!(selected.selected, selected_again.selected);
    assert!(
        raw.installed_overload_observed(
            &id,
            FunctionKind::Scalar,
            &selected.selected.overload,
            &Control
        )
        .unwrap()
        .checked_installation()
        .is_none()
    );
    assert!(matches!(
        repeated.prepare_fresh(&selected_again, &Control),
        Err(FunctionSpecializationFailure::MissingPureImplementation(key)) if key == selected.selected.overload
    ));
    original.prepare_fresh(&selected, &Control).unwrap();
}
