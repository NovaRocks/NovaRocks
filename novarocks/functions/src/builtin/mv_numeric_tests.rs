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

use super::*;
use crate::builtin::catalogue::builtin_engine_function_catalog;
use arrow_array::{
    Array, ArrayRef, BooleanArray, Decimal128Array, Float64Array, Int64Array, StructArray,
};
use novarocks_type_contract::{
    CompileControlError, DecimalOverflowPolicy, ExpressionUseId, RelationCallId,
    RelationEffectContext, SemanticParameters,
};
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
        ("__mv_count_state", FunctionKind::Aggregate),
        ("__mv_sum_state", FunctionKind::Aggregate),
        ("__mv_sum_finish", FunctionKind::Scalar),
        ("__mv_sum_delta", FunctionKind::Aggregate),
        ("__mv_sum_apply", FunctionKind::Scalar),
        ("__mv_group_count_apply", FunctionKind::Scalar),
        ("__mv_count_apply", FunctionKind::Scalar),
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
            state_context: novarocks_type_contract::ExpressionEffectContext {
                use_id: ExpressionUseId::new(111),
                region: novarocks_type_contract::EvaluationRegionId::new(0),
                demand: novarocks_type_contract::EvaluationDemand::Value,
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
    let mut states = AggregateStateColumn::try_new(
        handle.clone(),
        crate::builtin::array_invocation_test_support::Host::with_limit(usize::MAX),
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
    states.emit_evaluation(&[0], 1, &Control).unwrap()
}

fn run_merge(handle: &PreparedAggregateHandle, partial: &ArrayRef) -> ArrayRef {
    let mut states = AggregateStateColumn::try_new(
        handle.clone(),
        crate::builtin::array_invocation_test_support::Host::with_limit(usize::MAX),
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
    states.emit_evaluation(&[0], 1, &Control).unwrap()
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
    use novarocks_type_contract::{EvaluationDemand, EvaluationRegionId, ExpressionEffectContext};
    let request = request(arguments);
    let selected = route.bind(catalog.metadata(), request, &Control).unwrap();
    let layout = Arc::new(selected.selected);
    let context = ExpressionEffectContext {
        use_id: ExpressionUseId::new(9),
        region: EvaluationRegionId::new(0),
        demand: EvaluationDemand::Value,
    };
    let uses = (1..=arguments.len())
        .map(|id| Some(ExpressionUseId::new(id as u32)))
        .collect::<Vec<_>>();
    let prepared = catalog
        .prepare_fresh(
            CallEffectInput {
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
            },
            layout.clone(),
            PureCallPreparation::Scalar {
                arguments: ScopedExpressionEffects::pure_value(context),
            },
            &Control,
        )
        .unwrap();
    let PreparedPureKernel::Scalar(kernel) = prepared.prepared() else {
        panic!("MV SUM finalizer prepares a scalar");
    };
    let host = crate::builtin::array_invocation_test_support::Host::with_limit(usize::MAX);
    let mut instance =
        ScalarEvaluationInstance::instantiate_with_allocator(kernel.clone(), Some(host.clone()))?;
    let values = lanes
        .iter()
        .map(EvaluatedArgument::Column)
        .collect::<Vec<_>>();
    let result = instance
        .evaluate(Selection::all(1), &values, &Control)
        .map(|output| output.values().clone());
    drop(instance);
    host.released();
    result
}

#[test]
fn mv_numeric_cold_finalizer_returns_empty_finite_and_original_overflow() {
    use novarocks_failure_contract::FailureProjection;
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
    use novarocks_failure_contract::FailureProjection;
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
                    crate::aggregate_maintenance::MV_AGGREGATE_STATE_INCONSISTENT,
                );
            }
        }
    }
}

#[test]
fn mv_numeric_bigint_avg_proof_keeps_original_bits_and_refuses_unproved_groups() {
    use novarocks_failure_contract::{FailureClass, FailureProjection};
    let catalog = sealed();
    let args = [
        value(DataType::Float64, true),
        value(DataType::Int64, false),
        value(DataType::Decimal128(38, 0), true),
    ];
    let evaluate = |original, count, magnitude| {
        let lanes = [
            Arc::new(Float64Array::from(vec![original])) as ArrayRef,
            single_count(Some(count)),
            Arc::new(
                Decimal128Array::from(vec![magnitude])
                    .with_precision_and_scale(38, 0)
                    .unwrap(),
            ) as ArrayRef,
        ];
        run_scalar(
            &catalog,
            MvNumericKernel::AvgBigintProve,
            &args,
            DecimalOverflowPolicy::ReportError,
            &lanes,
        )
    };
    for (original, count, magnitude) in [
        (None, 0, None),
        (
            Some(0.0),
            2,
            Some(9_007_199_254_740_993 + 9_007_199_254_740_992),
        ),
        (Some(-7.0 / 3.0), 3, Some(7)),
    ] {
        let output = evaluate(original, count, magnitude).unwrap();
        let output = output.as_any().downcast_ref::<Float64Array>().unwrap();
        assert_eq!(
            (!output.is_null(0)).then(|| output.value(0).to_bits()),
            original.map(f64::to_bits),
        );
    }
    let failure = evaluate(Some(0.0), 3, Some((1_i128 << 53) + 1))
        .unwrap_err()
        .failure_fact();
    assert_eq!(failure.class(), FailureClass::Unsupported);
    assert_eq!(failure.reason(), MV_BIGINT_AVERAGE_REPRODUCIBILITY_UNPROVEN);
    let inconsistent = evaluate(Some(0.0), 1, None).unwrap_err().failure_fact();
    assert_eq!(inconsistent.reason(), MV_AGGREGATE_STATE_INCONSISTENT);
}

#[test]
fn mv_numeric_boolean_transition_validates_combined_cardinality_before_storage() {
    use novarocks_failure_contract::FailureProjection;
    let catalog = sealed();
    let arguments = (0..8)
        .map(|ordinal| value(DataType::Int64, ordinal < 3))
        .collect::<Vec<_>>();
    let apply = |counts: [Option<i64>; 8]| {
        let lanes = counts.map(single_count);
        run_scalar(
            &catalog,
            MvNumericKernel::BoolApply,
            &arguments,
            DecimalOverflowPolicy::ReportError,
            &lanes,
        )
    };
    let valid = apply([
        Some(1),
        Some(1),
        Some(2),
        Some(0),
        Some(1),
        Some(0),
        Some(0),
        Some(1),
    ])
    .unwrap();
    let valid = valid.as_any().downcast_ref::<StructArray>().unwrap();
    assert_eq!(
        valid
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        0
    );
    assert_eq!(
        valid
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        1
    );
    for contradictions in [
        // Each count individually fits the group, but the two counts together do not.
        [
            None,
            None,
            None,
            Some(1),
            Some(0),
            Some(1),
            Some(0),
            Some(1),
        ],
        // A positive contribution cannot cover an excess old FALSE retraction.
        [
            Some(0),
            Some(1),
            Some(1),
            Some(0),
            Some(0),
            Some(2),
            Some(2),
            Some(1),
        ],
    ] {
        let error = apply(contradictions).unwrap_err();
        assert_eq!(
            error.failure_fact().reason(),
            MV_AGGREGATE_STATE_INCONSISTENT
        );
    }
}

#[test]
fn mv_numeric_signed_sum_preserves_retraction_evidence_across_exchange() {
    use novarocks_failure_contract::FailureProjection;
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
fn mv_numeric_count_checks_absence_group_bounds_and_excess_before_netting() {
    use novarocks_failure_contract::FailureProjection;
    let catalog = sealed();
    let ordinary_group = [
        value(DataType::Int64, true),
        value(DataType::Int64, false),
        value(DataType::Int64, false),
    ];
    let row = run_scalar(
        &catalog,
        MvNumericKernel::GroupCountApply,
        &ordinary_group,
        DecimalOverflowPolicy::ReportError,
        &[
            single_count(None),
            single_count(Some(2)),
            single_count(Some(0)),
        ],
    )
    .unwrap();
    assert_eq!(
        row.as_any().downcast_ref::<Int64Array>().unwrap().value(0),
        2
    );
    let err = run_scalar(
        &catalog,
        MvNumericKernel::GroupCountApply,
        &ordinary_group,
        DecimalOverflowPolicy::ReportError,
        &[
            single_count(Some(1)),
            single_count(Some(2)),
            single_count(Some(2)),
        ],
    )
    .unwrap_err();
    assert_eq!(err.failure_fact().reason(), MV_AGGREGATE_STATE_INCONSISTENT);

    let ordinary_count = [
        value(DataType::Int64, true),
        value(DataType::Int64, true),
        value(DataType::Int64, false),
        value(DataType::Int64, false),
        value(DataType::Int64, false),
    ];
    let count = |next_rows| {
        run_scalar(
            &catalog,
            MvNumericKernel::CountApply,
            &ordinary_count,
            DecimalOverflowPolicy::ReportError,
            &[
                single_count(Some(1)),
                single_count(Some(2)),
                single_count(Some(1)),
                single_count(Some(0)),
                single_count(Some(next_rows)),
            ],
        )
    };
    let err = count(1).unwrap_err();
    assert_eq!(err.failure_fact().reason(), MV_AGGREGATE_STATE_INCONSISTENT);
    assert_eq!(
        count(2)
            .unwrap()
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
    let output = run_build(&handle, &[values], 4);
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
