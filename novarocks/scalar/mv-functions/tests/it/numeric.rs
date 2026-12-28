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

use super::fixture::*;
use arrow_array::{
    Array, ArrayRef, BooleanArray, Decimal128Array, Float64Array, Int64Array, StructArray,
};
use arrow_schema::{DataType, Field};
use novarocks_functions::testkit::checked_evaluation::CheckedScalar;
use novarocks_functions::{
    testkit::{
        CallBinding, CallCase, CompileRecorder, CountingAllocator, EvaluationRecorder,
        PreparedCallPair,
    },
    *,
};
use novarocks_scalar_types::DecimalOverflowPolicy;
use std::sync::Arc;

fn run_scalar(
    catalog: &PureEngineFunctionCatalog,
    route: MvNumericKernel,
    arguments: &[FunctionArgument],
    policy: DecimalOverflowPolicy,
    lanes: &[ArrayRef],
) -> Result<ArrayRef, KernelFailure> {
    use novarocks_failure_types::FailureProjection;
    let function = FunctionId::try_new(route.function_id()).unwrap();
    let mut call = CallCase::scalar(
        route.name(),
        catalog,
        CallBinding::Trusted(&function),
        arguments,
    );
    call.decimal_overflow_policy = policy;
    let control = CompileRecorder::new(None);
    let bound = call.bind(&control).unwrap();
    let data = route == MvNumericKernel::DistinctRepairReceipt;
    let summary = catalog
        .installed_overload_observed(
            &function,
            FunctionKind::Scalar,
            &bound.selected.overload,
            &control,
        )
        .unwrap()
        .static_scalar_effects_observed(&function, &bound.selected, &control)
        .unwrap();
    assert!(summary.own_effects.may_raise_row_error);
    assert_eq!(summary.own_effects.may_raise_invocation_data, data);
    let fresh = call.prepare_fresh(&bound, &control).unwrap();
    let frozen = call
        .prepare_frozen(&bound, fresh.call_contract().effects(), &control)
        .unwrap();
    let pair = PreparedCallPair::try_new(bound, fresh, frozen).unwrap();
    let evaluate = |prepared: &PureCallSpecialization, broadcast: bool| {
        let effects = prepared.effects();
        assert_eq!(
            effects
                .for_use(effects.context())
                .unwrap()
                .may_raise_invocation_data,
            data
        );
        let PreparedPureKernel::Scalar(kernel) = prepared.prepared() else {
            panic!("expected scalar")
        };
        assert!(!kernel.permits_selected_row_reuse());
        assert!((0..arguments.len()).all(|i| kernel.supports_scalar_broadcast(i)));
        assert!(kernel.instance_inline_allocation_bytes() > 0);
        assert!(kernel.invocation_resource_profile().is_none());
        assert!(ScalarEvaluationInstance::instantiate(kernel.clone()).is_err());
        let host = Arc::new(CountingAllocator::new(usize::MAX));
        let mut instance = ScalarEvaluationInstance::instantiate_with_allocator(
            kernel.clone(),
            Some(host.clone()),
        )
        .unwrap();
        assert!(instance.retained_bytes().unwrap() <= instance.retained_upper_bound());
        let args = lanes
            .iter()
            .map(|lane| {
                if broadcast {
                    EvaluatedArgument::Scalar(lane)
                } else {
                    EvaluatedArgument::Column(lane)
                }
            })
            .collect::<Vec<_>>();
        let evaluation = EvaluationRecorder::new(false, None);
        let result = instance
            .evaluate_checked(Selection::all(1), &args, &evaluation)
            .map(|output| {
                assert!(output.errors().is_empty());
                output.values().clone()
            });
        assert!(evaluation.snapshot().violation.is_none());
        drop(instance);
        assert_eq!(host.outstanding(), 0);
        result
    };
    let fresh = evaluate(pair.fresh(), false);
    let frozen = evaluate(pair.frozen(), true);
    match (&fresh, &frozen) {
        (Ok(left), Ok(right)) => assert_eq!(left.to_data(), right.to_data()),
        (Err(left), Err(right)) => assert_eq!(left.failure_fact(), right.failure_fact()),
        _ => panic!("different fresh and frozen results: {fresh:?} and {frozen:?}"),
    }
    fresh
}
fn single_count(count: Option<i64>) -> ArrayRef {
    Arc::new(Int64Array::from(vec![count]))
}

#[test]
fn mv_numeric_bigint_avg_proof_keeps_original_bits_and_refuses_unproved_groups() {
    use novarocks_failure_types::{FailureClass, FailureProjection};
    let catalog = catalogue();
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
            catalog,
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
    use novarocks_failure_types::FailureProjection;
    let catalog = catalogue();
    let arguments = (0..8)
        .map(|ordinal| value(DataType::Int64, ordinal < 3))
        .collect::<Vec<_>>();
    let apply = |counts: [Option<i64>; 8]| {
        let lanes = counts.map(single_count);
        run_scalar(
            catalog,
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
fn mv_numeric_count_checks_absence_group_bounds_and_excess_before_netting() {
    use novarocks_failure_types::FailureProjection;
    let catalog = catalogue();
    let ordinary_group = [
        value(DataType::Int64, true),
        value(DataType::Int64, false),
        value(DataType::Int64, false),
    ];
    let row = run_scalar(
        catalog,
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
        catalog,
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
            catalog,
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
fn mv_distinct_repair_kernel_distinguishes_global_initial_and_repaired_rows() {
    use novarocks_failure_types::{FailureClass, FailureProjection};

    let catalog = catalogue();
    let arguments = [
        value(DataType::Boolean, false),
        value(DataType::Int64, false),
        value(DataType::Int64, false),
        value(DataType::Int64, true),
        value(DataType::Int64, true),
        value(DataType::Int64, true),
        value(DataType::Int64, true),
        value(DataType::Int64, true),
    ];
    let run = |global, counts: [Option<i64>; 7]| {
        let mut lanes: Vec<ArrayRef> = vec![Arc::new(BooleanArray::from(vec![global]))];
        lanes.extend(counts.into_iter().map(single_count));
        run_scalar(
            catalog,
            MvNumericKernel::DistinctRepairReceipt,
            &arguments,
            DecimalOverflowPolicy::ReportError,
            &lanes,
        )
        .map(|output| {
            output
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .iter()
                .next()
                .unwrap()
        })
    };
    assert_eq!(
        run(true, [Some(0), Some(1), None, None, None, Some(0), Some(0)]),
        Ok(None),
    );
    assert_eq!(
        run(
            true,
            [
                Some(1),
                Some(1),
                Some(0),
                Some(1),
                Some(1),
                Some(0),
                Some(0)
            ]
        ),
        Ok(Some(0)),
    );
    assert_eq!(
        run(
            false,
            [Some(1), Some(0), Some(0), Some(1), Some(1), None, None]
        ),
        Ok(Some(0)),
    );
    assert_eq!(
        run(
            false,
            [Some(1), Some(0), Some(3), Some(2), Some(0), None, None]
        ),
        Ok(Some(2)),
    );
    for counts in [
        [Some(1), Some(0), Some(3), Some(2), Some(1), None, None],
        [
            Some(1),
            Some(1),
            Some(3),
            Some(2),
            Some(1),
            Some(2),
            Some(1),
        ],
        [
            Some(1),
            Some(2),
            Some(3),
            Some(2),
            Some(1),
            Some(3),
            Some(1),
        ],
    ] {
        assert_eq!(
            run(false, counts).unwrap_err().failure_fact().class(),
            FailureClass::Data,
        );
    }
}

#[test]
fn mv_repair_rows_receipt_prepares_without_an_ordinary_aggregate() {
    use novarocks_failure_types::{FailureClass, FailureProjection};

    let catalog = catalogue();
    let arguments = [
        value(DataType::Boolean, false),
        value(DataType::Int64, false),
        value(DataType::Int64, false),
        value(DataType::Int64, true),
        value(DataType::Int64, true),
        value(DataType::Int64, true),
    ];
    let run = |global, counts: [Option<i64>; 5]| {
        let mut lanes: Vec<ArrayRef> = vec![Arc::new(BooleanArray::from(vec![global]))];
        lanes.extend(counts.into_iter().map(single_count));
        run_scalar(
            catalog,
            MvNumericKernel::RepairRowsReceipt,
            &arguments,
            DecimalOverflowPolicy::ReportError,
            &lanes,
        )
        .map(|output| {
            output
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .iter()
                .next()
                .unwrap()
        })
    };
    assert_eq!(
        run(false, [Some(1), Some(1), Some(3), Some(1), Some(3)]),
        Ok(Some(1))
    );
    assert_eq!(
        run(false, [Some(1), Some(0), Some(3), Some(0), None]),
        Ok(Some(0))
    );
    assert_eq!(run(true, [Some(0), Some(1), None, None, Some(0)]), Ok(None));
    let error = run(false, [Some(1), Some(0), Some(3), Some(1), None]).unwrap_err();
    assert_eq!(error.failure_fact().class(), FailureClass::Invariant);
    assert_eq!(
        error.failure_fact().reason(),
        MV_AGGREGATE_STATE_INCONSISTENT
    );
}

#[test]
fn previous_average_keeps_original_bits_and_rejects_an_impossible_group() {
    use novarocks_failure_types::FailureProjection;
    let arguments = [
        value(DataType::Boolean, false),
        value(DataType::Int64, true),
        value(DataType::Float64, true),
    ];
    let previous = |v: f64| {
        run_scalar(
            catalogue(),
            MvNumericKernel::AvgBigintPrevious,
            &arguments,
            DecimalOverflowPolicy::ReportError,
            &[
                Arc::new(BooleanArray::from(vec![false])),
                single_count(Some(3)),
                Arc::new(Float64Array::from(vec![v])),
            ],
        )
    };
    let x = 7.0_f64 / 3.0;
    let output = previous(x).unwrap();
    assert_eq!(
        output
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap()
            .value(0)
            .to_bits(),
        x.to_bits()
    );
    assert_eq!(
        previous(-0.0).unwrap_err().failure_fact().reason(),
        MV_AGGREGATE_STATE_INCONSISTENT
    );
}

#[test]
fn ordinary_numeric_witnesses_determine_the_result_before_program_resolution() {
    use DataType::{Boolean, Decimal128, FixedSizeBinary, Int64};
    use MvNumericKernel::*;
    let count = || value(Int64, false);
    for route in [BoolAndFinalize, BoolOrFinalize] {
        let mut args = [count(), count(), count(), value(Boolean, true)];
        assert_dependent(
            route.name(),
            route.function_id(),
            &args,
            &FunctionValueType::new(Boolean, true),
            false,
        );
        args[3] = count();
        assert_rejected(route.name(), route.function_id(), &args);
    }
    for (finish, apply, input, width, expected) in [
        (SumFinalize, SumApply, Int64, 16, Int64),
        (
            SumFinalize,
            SumApply,
            Decimal128(38, 2),
            32,
            Decimal128(38, 2),
        ),
        (
            AvgDecimalFinalize,
            AvgDecimalApply,
            Decimal128(7, 2),
            32,
            Decimal128(38, 8),
        ),
    ] {
        let witness = value(input.clone(), true);
        let mut finish_args = [
            value(FixedSizeBinary(width), false),
            count(),
            count(),
            value(input.clone(), true),
        ];
        assert_dependent(
            finish.name(),
            finish.function_id(),
            &finish_args,
            &FunctionValueType::new(expected, true),
            finish == SumFinalize,
        );
        finish_args[1] = value(Int64, true);
        assert_rejected(finish.name(), finish.function_id(), &finish_args);
        let state = FunctionValueType::new(
            DataType::Struct(
                [
                    Arc::new(Field::new("_sum", FixedSizeBinary(width), false)),
                    Arc::new(Field::new("_non_nulls", Int64, false)),
                ]
                .into(),
            ),
            false,
        );
        let mut apply_args = [
            value(FixedSizeBinary(width), true),
            value(Int64, true),
            value(Int64, true),
            value(FixedSizeBinary(width), false),
            count(),
            count(),
            count(),
            witness,
        ];
        assert_dependent(
            apply.name(),
            apply.function_id(),
            &apply_args,
            &state,
            false,
        );
        apply_args[7] = value(Boolean, true);
        assert_rejected(apply.name(), apply.function_id(), &apply_args);
    }
}

#[test]
fn checked_group_transition_releases_its_host_and_never_returns_a_prefix() {
    use novarocks_failure_types::FailureProjection;
    use novarocks_functions::testkit::Injection;
    let route = MvNumericKernel::GroupCountApply;
    let function = FunctionId::try_new(route.function_id()).unwrap();
    let arguments = [
        value(DataType::Int64, true),
        value(DataType::Int64, false),
        value(DataType::Int64, false),
    ];
    let call = CallCase::scalar(
        route.name(),
        catalogue(),
        CallBinding::Trusted(&function),
        &arguments,
    );
    let control = CompileRecorder::new(None);
    let selected = call.bind(&control).unwrap();
    let prepared = call.prepare_fresh(&selected, &control).unwrap();
    let PreparedPureKernel::Scalar(kernel) = prepared.prepared() else {
        panic!("expected scalar")
    };

    let denied = Arc::new(CountingAllocator::new(0));
    assert!(matches!(
        ScalarEvaluationInstance::instantiate_with_allocator(kernel.clone(), Some(denied.clone())),
        Err(KernelFailure::ResourceExhausted)
    ));
    assert_eq!(denied.outstanding(), 0);

    let old = Arc::new(Int64Array::from(vec![Some(5), Some(0)])) as ArrayRef;
    let inserted = single_count(Some(1));
    let retracted = single_count(Some(1));
    let values = [
        EvaluatedArgument::Column(&old),
        EvaluatedArgument::Scalar(&inserted),
        EvaluatedArgument::Scalar(&retracted),
    ];
    let host = Arc::new(CountingAllocator::new(usize::MAX));
    let instantiate = || {
        ScalarEvaluationInstance::instantiate_with_allocator(kernel.clone(), Some(host.clone()))
            .unwrap()
    };
    let first = Selection::try_sparse(2, &[0]).unwrap();
    let accepted = EvaluationRecorder::new(false, None);
    let mut instance = instantiate();
    let output = instance
        .evaluate_checked(first, &values, &accepted)
        .unwrap();
    assert_eq!(
        output
            .values()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values()
            .as_ref(),
        &[5]
    );
    drop(output);
    let error = instance
        .evaluate(
            Selection::all(2),
            &values,
            &EvaluationRecorder::new(false, None),
        )
        .unwrap_err();
    assert_eq!(
        error.failure_fact().reason(),
        MV_AGGREGATE_STATE_INCONSISTENT
    );
    assert!(matches!(
        instance.evaluate(first, &values, &EvaluationRecorder::new(false, None)),
        Err(KernelFailure::InstanceFailed)
    ));
    drop(instance);
    assert_eq!(host.outstanding(), 0);
    let trace = accepted.snapshot();
    assert!(trace.violation.is_none());
    assert!(!trace.injectable_positions().is_empty());
    for position in trace.injectable_positions() {
        let stop = EvaluationRecorder::new(
            false,
            Some(Injection {
                position,
                cause: KernelFailure::Cancelled,
            }),
        );
        let mut instance = instantiate();
        assert!(matches!(
            instance.evaluate(first, &values, &stop),
            Err(KernelFailure::Cancelled)
        ));
        assert!(stop.snapshot().violation.is_none());
        drop(instance);
        assert_eq!(host.outstanding(), 0);
    }
}
