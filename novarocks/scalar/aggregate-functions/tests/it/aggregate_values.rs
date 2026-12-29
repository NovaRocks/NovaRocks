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

use std::{
    cmp::Ordering::{Equal, Greater, Less},
    sync::Arc,
    time::Duration,
};

use super::approximate_aggregates::evaluate;
use crate::catalogue::builtin_engine_function_catalog;
use arrow_array::{
    Array, ArrayRef, BooleanArray, Decimal128Array, Float32Array, Float64Array, Int64Array,
};
use arrow_schema::DataType;
use novarocks_functions::AggregateExtremumState;
use novarocks_functions::AggregateMaintenanceAdmission;
use novarocks_functions::AggregateMaintenanceContract;
use novarocks_functions::AggregateMaintenanceError;
use novarocks_functions::AggregateMaintenanceKind;
use novarocks_functions::AggregateMaintenanceUpdate;
use novarocks_functions::AggregateMaintenanceValue;
use novarocks_functions::AggregateNumericResult;
use novarocks_functions::AggregateNumericState;
use novarocks_functions::AggregateReproducibility;
use novarocks_functions::AggregateStateInconsistency;
use novarocks_functions::ExactSumI256V1;
use novarocks_functions::FunctionArgument;
use novarocks_functions::FunctionBindingRequest;
use novarocks_functions::FunctionKind;
use novarocks_functions::FunctionValueType;
use novarocks_functions::KernelEvaluationControl;
use novarocks_functions::KernelFailure;
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, DecimalOverflowPolicy, PureCompileControl,
};

use novarocks_functions::aggregate_scalar::ExtremaDirection;

#[test]
fn aggregate_values_extrema_disfavor_nan_and_keep_equal_zero() {
    let min = ExtremaDirection::Minimum;
    let max = ExtremaDirection::Maximum;
    assert_eq!(min.compare_float(f64::INFINITY, f64::NAN), Less);
    assert_eq!(max.compare_float(f64::NEG_INFINITY, f64::NAN), Greater);
    for direction in [min, max] {
        assert_eq!(direction.compare_float(-0.0, 0.0), Equal);
        assert_eq!(direction.compare_float(f64::NAN, -f64::NAN), Equal);
    }
}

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
        panic!("aggregate maintenance never waits")
    }
}

#[test]
fn ordered_topn_distinct_count_chain_is_refused_before_compilation() {
    use novarocks_functions::{
        AggregateKernelPhase, AggregatePreparationOptions, CallArgumentUses, CallEffectInput,
        FunctionSpecializationFailure, PureCallPreparation, ScopedRelationalEffects,
    };
    use novarocks_scalar_types::{
        CallProofScope, ExpressionEffects, RelationCallId, RelationEffectContext,
        SemanticParameters,
    };

    // Install only ordinary COUNT so a DISTINCT rewrite cannot select another owner.
    let definition = builtin_engine_function_catalog()
        .definition("count", FunctionKind::Aggregate)
        .unwrap();
    let catalog = novarocks_functions::testkit::installed_functions(|builder| {
        builder.register(definition.clone())
    });
    let request = FunctionBindingRequest {
        arguments: &[],
        logical_argument_count: 0,
        expected_result_type: None,
    };
    let count = catalog
        .metadata()
        .resolve_bound_user("count", FunctionKind::Aggregate, request, &Control)
        .unwrap();
    let selected = Arc::new(count.selected);
    let context = RelationEffectContext::call(RelationCallId::new(0));
    let parameters = SemanticParameters::try_new([]).unwrap();
    let result = catalog.prepare_fresh(
        CallEffectInput {
            context: context.into(),
            argument_uses: CallArgumentUses::SelectedChannels(&[]),
            function_id: &count.function_id,
            kind: FunctionKind::Aggregate,
            selected: selected.as_ref(),
            request,
            environment: &[],
            parameters: &parameters,
            decimal_overflow_policy: DecimalOverflowPolicy::ReportError,
            proof_scope: CallProofScope::Relation(context.identity),
        },
        Arc::clone(&selected),
        PureCallPreparation::Aggregate {
            arguments: ScopedRelationalEffects::primitive(context, ExpressionEffects::PURE_VALUE),
            options: AggregatePreparationOptions {
                state_interpretation: None,
                phase: AggregateKernelPhase::Partial,
                distinct: true,
                order_keys: Arc::from([]),
                state_input_type: None,
            },
        },
        &Control,
    );
    match result {
        Err(FunctionSpecializationFailure::Kernel(KernelFailure::InvalidProgram(diagnostic))) => {
            assert_eq!(
                diagnostic.message(),
                "COUNT lifecycle does not implement DISTINCT or function ORDER BY"
            )
        }
        Err(other) => panic!("original COUNT preparation cause: {other}"),
        Ok(_) => panic!("COUNT DISTINCT must refuse before compilation"),
    }
}

fn contract(
    name: &str,
    input: Option<DataType>,
    distinct: bool,
    policy: DecimalOverflowPolicy,
) -> AggregateMaintenanceContract {
    declared_contract(
        name,
        input.map(|ty| FunctionValueType::new(ty, true)),
        distinct,
        policy,
    )
}

fn declared_contract(
    name: &str,
    input: Option<FunctionValueType>,
    distinct: bool,
    policy: DecimalOverflowPolicy,
) -> AggregateMaintenanceContract {
    let arguments = input.map(|value_type| FunctionArgument::Value {
        value_type,
        constant: None,
    });
    let arguments = arguments.as_slice();
    let binding = builtin_engine_function_catalog()
        .resolve_bound_user(
            name,
            FunctionKind::Aggregate,
            FunctionBindingRequest {
                arguments,
                logical_argument_count: arguments.len(),
                expected_result_type: None,
            },
            &Control,
        )
        .unwrap();
    AggregateMaintenanceContract::for_binding(&binding, distinct, policy, None).unwrap()
}

fn value(array: &ArrayRef, row: usize) -> AggregateMaintenanceValue<'_> {
    AggregateMaintenanceValue::try_new(array, row).unwrap()
}

#[test]
fn aggregate_maintenance_count_boolean_and_empty_states_keep_original_null_semantics() {
    let argument = Arc::new(BooleanArray::from(vec![None, Some(true), Some(false)])) as ArrayRef;
    let run = |name, ty, expected_empty, expected_nonempty, expected_all_null| {
        let bound = contract(name, ty, false, DecimalOverflowPolicy::ReportError);
        let empty = bound.numeric_empty_state().unwrap();
        assert_eq!(bound.finish_numeric(empty, 0).unwrap(), expected_empty);
        let all_rows = bound.input().is_none();
        let input = |row| (!all_rows).then(|| value(&argument, row));
        let mut first = bound.numeric_delta().unwrap();
        first.add(input(0), 1, &Control).unwrap();
        let mut second = bound.numeric_delta().unwrap();
        second.add(input(1), 1, &Control).unwrap();
        second.add(input(2), 1, &Control).unwrap();
        first.merge(second).unwrap();
        let maintained = first.apply(empty, 0, 3).unwrap();
        assert_eq!(
            bound.finish_numeric(maintained, 3).unwrap(),
            expected_nonempty
        );
        let mut deletion = bound.numeric_delta().unwrap();
        deletion.add(input(1), -1, &Control).unwrap();
        deletion.add(input(2), -1, &Control).unwrap();
        let still_a_group = deletion.apply(maintained, 3, 1).unwrap();
        assert_eq!(
            bound.finish_numeric(still_a_group, 1).unwrap(),
            expected_all_null
        );
    };
    use AggregateNumericResult::{Boolean, Count};
    run("count", None, Count(0), Count(3), Count(1));
    run(
        "count",
        Some(DataType::Boolean),
        Count(0),
        Count(2),
        Count(0),
    );
    run(
        "bool_or",
        Some(DataType::Boolean),
        Boolean(None),
        Boolean(Some(true)),
        Boolean(None),
    );
    run(
        "bool_and",
        Some(DataType::Boolean),
        Boolean(None),
        Boolean(Some(false)),
        Boolean(None),
    );
}

#[test]
fn aggregate_maintenance_decimal_sum_persists_wide_negative_and_overflowing_values() {
    let max = 99_999_999_999_999_999_999_999_999_999_999_999_999_i128;
    let input = Arc::new(
        Decimal128Array::from(vec![Some(max), Some(max), Some(-14), None])
            .with_precision_and_scale(38, 2)
            .unwrap(),
    ) as ArrayRef;
    let ty = input.data_type().clone();
    let bound = contract(
        "sum",
        Some(ty.clone()),
        false,
        DecimalOverflowPolicy::OutputNull,
    );
    let strict = contract("sum", Some(ty), false, DecimalOverflowPolicy::ReportError);
    assert_eq!(bound.kind(), AggregateMaintenanceKind::Reversible);
    let empty = bound.numeric_empty_state().unwrap();
    assert_eq!(
        bound.finish_numeric(empty, 0).unwrap(),
        AggregateNumericResult::Decimal128(None)
    );
    let mut insert = bound.numeric_delta().unwrap();
    insert.add(Some(value(&input, 0)), 1, &Control).unwrap();
    insert.add(Some(value(&input, 1)), 1, &Control).unwrap();
    let AggregateNumericState::SumI256 { sum, non_nulls } = insert.apply(empty, 0, 2).unwrap()
    else {
        panic!("wide persisted state");
    };
    assert_eq!(non_nulls, 2);
    let encoded = sum.encode();
    assert_eq!(
        encoded,
        (arrow_buffer::i256::from_i128(max) * arrow_buffer::i256::from_i128(2)).to_be_bytes()
    );
    let restored = AggregateNumericState::SumI256 {
        sum: ExactSumI256V1::decode(encoded),
        non_nulls,
    };
    assert!(matches!(
        bound.finish_numeric(restored, 2),
        Err(AggregateMaintenanceError::Kernel(_))
    ));
    use novarocks_failure_types::FailureProjection;
    let Err(AggregateMaintenanceError::Kernel(maintained_overflow)) =
        strict.finish_numeric(restored, 2)
    else {
        panic!("the ordinary strict SUM overflow policy still applies");
    };
    let ordinary_overflow = evaluate("sum", std::slice::from_ref(&input), &[0, 1]).unwrap_err();
    assert_eq!(
        maintained_overflow.failure_fact(),
        ordinary_overflow.failure_fact()
    );
    let mut update = bound.numeric_delta().unwrap();
    update.add(Some(value(&input, 1)), -1, &Control).unwrap();
    update.add(Some(value(&input, 2)), 1, &Control).unwrap();
    update.add(Some(value(&input, 3)), 1, &Control).unwrap();
    let result = bound
        .finish_numeric(update.apply(restored, 2, 3).unwrap(), 3)
        .unwrap();
    let oracle = evaluate("sum", &[input], &[0, 2, 3]).unwrap();
    let oracle = oracle.as_any().downcast_ref::<Decimal128Array>().unwrap();
    assert_eq!(oracle.value(0), max - 14);
    assert_eq!(
        result,
        AggregateNumericResult::Decimal128(Some(oracle.value(0)))
    );
}

#[test]
fn aggregate_maintenance_checked_sum_rebuilds_and_decimal_average_divides_before_narrowing() {
    use novarocks_failure_types::FailureProjection;
    let integers: ArrayRef = Arc::new(Int64Array::from(vec![i64::MAX, 1, -1]));
    let sum = contract(
        "sum",
        Some(DataType::Int64),
        false,
        DecimalOverflowPolicy::OutputNull,
    );
    assert_eq!(sum.kind(), AggregateMaintenanceKind::Recompute);
    let mut checked = sum.numeric_delta().unwrap();
    for row in [0, 1] {
        checked
            .add(Some(value(&integers, row)), 1, &Control)
            .unwrap();
        let result = checked.check_positive_sum();
        if row == 0 {
            result.unwrap();
        } else {
            let err = evaluate("sum", std::slice::from_ref(&integers), &[0, 1, 2]).unwrap_err();
            assert_eq!(result.unwrap_err().failure_fact(), err.failure_fact());
        }
    }
    let mut checked = sum.numeric_delta().unwrap();
    for row in [0, 2, 1] {
        checked
            .add(Some(value(&integers, row)), 1, &Control)
            .unwrap();
        checked.check_positive_sum().unwrap();
    }
    let state = checked
        .apply(sum.numeric_empty_state().unwrap(), 0, 3)
        .unwrap();
    assert_eq!(
        sum.finish_numeric(state, 3).unwrap(),
        AggregateNumericResult::BigInt(Some(i64::MAX))
    );

    let d = 10_i128.pow(38) - 1;
    let decimals: ArrayRef = Arc::new(
        Decimal128Array::from(vec![d, d - 1])
            .with_precision_and_scale(38, 0)
            .unwrap(),
    );
    let avg = contract(
        "avg",
        Some(decimals.data_type().clone()),
        false,
        DecimalOverflowPolicy::ReportError,
    );
    assert_eq!(avg.kind(), AggregateMaintenanceKind::Reversible);
    let mut delta = avg.numeric_delta().unwrap();
    for row in 0..2 {
        delta.add(Some(value(&decimals, row)), 1, &Control).unwrap();
    }
    let state = delta
        .apply(avg.numeric_empty_state().unwrap(), 0, 2)
        .unwrap();
    assert_eq!(
        avg.finish_numeric(state, 2).unwrap(),
        AggregateNumericResult::Decimal128(Some(d))
    );
}

#[test]
fn aggregate_maintenance_avg_keeps_original_floating_order_and_decimal_rounding() {
    let integers = Arc::new(Int64Array::from(vec![
        9_007_199_254_740_993,
        -9_007_199_254_740_992,
    ])) as ArrayRef;
    let average = contract(
        "avg",
        Some(DataType::Int64),
        false,
        DecimalOverflowPolicy::ReportError,
    );
    assert_eq!(average.kind(), AggregateMaintenanceKind::Recompute);
    assert_eq!(
        average.admission(),
        AggregateMaintenanceAdmission::RequiresReproducibility(
            AggregateReproducibility::FloatingAverageOrder
        )
    );
    let ordinary = evaluate("avg", std::slice::from_ref(&integers), &[0, 1]).unwrap();
    assert_eq!(
        ordinary
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap()
            .value(0)
            .to_bits(),
        0.0_f64.to_bits()
    );
    let mut average_delta = average.recompute_delta().unwrap();
    average_delta
        .add(value(&integers, 0), -1, &Control)
        .unwrap();
    assert!(matches!(
        average_delta.apply(value(&ordinary, 0)).unwrap(),
        AggregateMaintenanceUpdate::NeedsRecompute
    ));

    let decimals = Arc::new(
        Decimal128Array::from(vec![-12, 10, -15])
            .with_precision_and_scale(12, 1)
            .unwrap(),
    ) as ArrayRef;
    let average = contract(
        "avg",
        Some(decimals.data_type().clone()),
        false,
        DecimalOverflowPolicy::ReportError,
    );
    assert_eq!(
        average.admission(),
        AggregateMaintenanceAdmission::Supported
    );
    let mut delta = average.numeric_delta().unwrap();
    for row in 0..decimals.len() {
        delta.add(Some(value(&decimals, row)), 1, &Control).unwrap();
    }
    let state = delta
        .apply(average.numeric_empty_state().unwrap(), 0, 3)
        .unwrap();
    let maintained = average.finish_numeric(state, 3).unwrap();
    let oracle = evaluate("avg", &[decimals], &[0, 1, 2]).unwrap();
    let oracle = oracle.as_any().downcast_ref::<Decimal128Array>().unwrap();
    assert_eq!(oracle.data_type(), &DataType::Decimal128(12, 1));
    assert_eq!(oracle.value(0), -6);
    assert_eq!(
        maintained,
        AggregateNumericResult::Decimal128(Some(oracle.value(0)))
    );
}

#[test]
fn aggregate_maintenance_count_distinct_defers_only_a_net_contribution() {
    let input = Arc::new(Int64Array::from(vec![Some(70), None, Some(30)])) as ArrayRef;
    let previous = Arc::new(Int64Array::from(vec![2])) as ArrayRef;
    let bound = contract(
        "count",
        Some(DataType::Int64),
        true,
        DecimalOverflowPolicy::ReportError,
    );
    assert_eq!(bound.kind(), AggregateMaintenanceKind::Recompute);
    let mut unchanged = bound.recompute_delta().unwrap();
    unchanged.add(value(&input, 1), -1, &Control).unwrap();
    unchanged.add(value(&input, 0), 0, &Control).unwrap();
    let AggregateMaintenanceUpdate::Ready(carried) = unchanged.apply(value(&previous, 0)).unwrap()
    else {
        panic!("null or cancelled changes do not invalidate count distinct");
    };
    assert!(Arc::ptr_eq(carried.array(), &previous));
    let mut changed = bound.recompute_delta().unwrap();
    changed.add(value(&input, 2), 1, &Control).unwrap();
    assert!(matches!(
        changed.apply(value(&previous, 0)).unwrap(),
        AggregateMaintenanceUpdate::NeedsRecompute
    ));
}

#[test]
fn aggregate_maintenance_checks_extremum_retraction_before_accepting_a_better_value_or_empty_group()
{
    let input = Arc::new(Int64Array::from(vec![5, 9, 10, 4])) as ArrayRef;
    let bound = contract(
        "min",
        Some(DataType::Int64),
        false,
        DecimalOverflowPolicy::ReportError,
    );
    for (old_rows, new_rows, insert_better) in [(3, 2, true), (2, 0, false)] {
        let mut delta = bound.extremum_delta().unwrap();
        delta.add(value(&input, 0), -2, &Control).unwrap();
        if insert_better {
            delta.add(value(&input, 3), 1, &Control).unwrap();
        }
        let result = delta.apply(
            AggregateExtremumState {
                value: Some(value(&input, 0)),
                multiplicity: 1,
                non_nulls: old_rows,
            },
            old_rows,
            new_rows,
            &Control,
        );
        assert!(matches!(
            result,
            Err(AggregateMaintenanceError::Inconsistent(
                AggregateStateInconsistency::ExcessRetraction {
                    required: 2,
                    available: 1
                }
            ))
        ));
    }
    let mut legal = bound.extremum_delta().unwrap();
    legal.add(value(&input, 0), -1, &Control).unwrap();
    legal.add(value(&input, 3), 1, &Control).unwrap();
    let AggregateMaintenanceUpdate::Ready(replacement) = legal
        .apply(
            AggregateExtremumState {
                value: Some(value(&input, 0)),
                multiplicity: 1,
                non_nulls: 3,
            },
            3,
            3,
            &Control,
        )
        .unwrap()
    else {
        panic!("positive extremum is proved");
    };
    assert_eq!(replacement.value.unwrap().row(), 3);
    assert_eq!(replacement.multiplicity, 1);
}

#[test]
fn aggregate_maintenance_char_extrema_preserve_winning_value_and_count() {
    use novarocks_scalar_types::{
        CharacterKind, CharacterType, ValueKind, ValueLayout, ValueTypeRef,
        ValueTypeStorageLifetime,
    };
    let storage = ValueTypeStorageLifetime::pure();
    let character = FunctionValueType::try_from_value(
        ValueTypeRef::try_new(
            ValueKind::BoundedCharacter(CharacterType::new(CharacterKind::Char, 2).unwrap()),
            true,
            storage.clone(),
        )
        .unwrap(),
        ValueLayout::try_new(&DataType::Utf8View, storage).unwrap(),
    )
    .unwrap();
    let data: ArrayRef = Arc::new(arrow_array::StringViewArray::from(vec!["a", "a\t"]));
    for (name, row, count) in [("min", 1, 2), ("max", 0, 1)] {
        let bound = declared_contract(
            name,
            Some(character.clone()),
            false,
            DecimalOverflowPolicy::ReportError,
        );
        let mut delta = bound.extremum_delta().unwrap();
        delta.add(value(&data, 1), 2, &Control).unwrap();
        let AggregateMaintenanceUpdate::Ready(updated) = delta
            .apply(
                AggregateExtremumState {
                    value: Some(value(&data, 0)),
                    multiplicity: 1,
                    non_nulls: 1,
                },
                1,
                3,
                &Control,
            )
            .unwrap()
        else {
            panic!("positive extremum is proved")
        };
        assert_eq!(updated.value.unwrap().row(), row);
        assert_eq!(updated.multiplicity, count);
        assert_eq!(updated.non_nulls, 3);
    }
}

#[test]
fn aggregate_maintenance_signed_zero_witnesses_preserve_visible_bits() {
    let input = Arc::new(Float32Array::from(vec![-0.0, 0.0, 3.0])) as ArrayRef;
    let reversed = Arc::new(Float32Array::from(vec![0.0, -0.0])) as ArrayRef;
    let real_bits = |array: &ArrayRef, row| {
        array
            .as_any()
            .downcast_ref::<Float32Array>()
            .unwrap()
            .value(row)
            .to_bits()
    };
    for name in ["min", "max"] {
        let bound = contract(
            name,
            Some(DataType::Float32),
            false,
            DecimalOverflowPolicy::ReportError,
        );
        assert_eq!(
            bound.admission(),
            AggregateMaintenanceAdmission::RequiresReproducibility(
                AggregateReproducibility::ExtremumRepresentative
            )
        );
        let initial = evaluate(name, std::slice::from_ref(&input), &[0, 1]).unwrap();
        let opposite_order = evaluate(name, std::slice::from_ref(&reversed), &[0, 1]).unwrap();
        assert_eq!(real_bits(&opposite_order, 0), 0x0000_0000);
        let mut mixture = bound.extremum_delta().unwrap();
        mixture.add(value(&input, 0), 1, &Control).unwrap();
        mixture.add(value(&input, 1), 1, &Control).unwrap();
        assert!(matches!(
            mixture
                .apply(AggregateExtremumState::empty(), 0, 2, &Control)
                .unwrap(),
            AggregateMaintenanceUpdate::NeedsRecompute
        ));
        assert_eq!(real_bits(&initial, 0), 0x8000_0000);
        for removed in [0, 1] {
            let mut delta = bound.extremum_delta().unwrap();
            delta.add(value(&input, removed), -1, &Control).unwrap();
            let old = AggregateExtremumState {
                value: Some(value(&input, 0)),
                multiplicity: 2,
                non_nulls: 2,
            };
            assert!(matches!(
                delta.apply(old, 2, 1, &Control).unwrap(),
                AggregateMaintenanceUpdate::NeedsRecompute
            ));
            let result = evaluate(name, std::slice::from_ref(&input), &[1 - removed]).unwrap();
            let expected = if removed == 0 { 0 } else { 0x8000_0000 };
            assert_eq!(real_bits(&result, 0), expected);
        }
        let mut swap_representative = bound.extremum_delta().unwrap();
        swap_representative
            .add(value(&input, 0), -1, &Control)
            .unwrap();
        swap_representative
            .add(value(&input, 1), 1, &Control)
            .unwrap();
        let old = AggregateExtremumState {
            value: Some(value(&input, 0)),
            multiplicity: 1,
            non_nulls: 1,
        };
        let AggregateMaintenanceUpdate::Ready(new) =
            swap_representative.apply(old, 1, 1, &Control).unwrap()
        else {
            panic!("known new representative after the only old representative was withdrawn");
        };
        let replacement = new.value.unwrap();
        let ordinary = evaluate(name, std::slice::from_ref(&input), &[1]).unwrap();
        assert_eq!(real_bits(&ordinary, 0), 0x0000_0000);
        assert_eq!(
            real_bits(replacement.array(), replacement.row()),
            real_bits(&ordinary, 0)
        );
        assert_ne!(
            real_bits(replacement.array(), replacement.row()),
            real_bits(&initial, 0)
        );
        assert_eq!((new.multiplicity, new.non_nulls), (1, 1));

        let mut uniform_zero = bound.extremum_delta().unwrap();
        uniform_zero.add(value(&input, 0), 2, &Control).unwrap();
        let AggregateMaintenanceUpdate::Ready(new) = uniform_zero
            .apply(AggregateExtremumState::empty(), 0, 2, &Control)
            .unwrap()
        else {
            panic!("two newly observed equal witnesses carry the same REAL representation");
        };
        let representative = new.value.unwrap();
        assert_eq!(
            real_bits(representative.array(), representative.row()),
            0x8000_0000
        );
        assert_eq!((new.multiplicity, new.non_nulls), (2, 2));

        let mut identical_witness = bound.extremum_delta().unwrap();
        identical_witness
            .add(value(&input, 2), -1, &Control)
            .unwrap();
        let old = AggregateExtremumState {
            value: Some(value(&input, 2)),
            multiplicity: 2,
            non_nulls: 2,
        };
        let AggregateMaintenanceUpdate::Ready(new) =
            identical_witness.apply(old, 2, 1, &Control).unwrap()
        else {
            panic!("an unambiguous equal representative stays directly maintainable");
        };
        assert_eq!(new.multiplicity, 1);
        assert_eq!(new.value.unwrap().row(), 2);
    }
}

#[test]
fn aggregate_maintenance_restores_exact_ordinary_selection_and_result() {
    use novarocks_functions::{AggregateMaintenancePreparationError, AggregateStateFormatIdentity};
    let bound = contract(
        "sum",
        Some(DataType::Int64),
        false,
        DecimalOverflowPolicy::ReportError,
    );
    let catalog = builtin_engine_function_catalog();
    let arguments = [FunctionArgument::Value {
        value_type: bound.input().unwrap().clone(),
        constant: None,
    }];
    let request = FunctionBindingRequest {
        arguments: &arguments,
        logical_argument_count: 1,
        expected_result_type: None,
    };
    let selected = catalog
        .resolve_bound_user("sum", FunctionKind::Aggregate, request, &Control)
        .unwrap();
    catalog
        .validate_bound(&selected, request, &Control)
        .unwrap();
    let restore = |ordinary, result| {
        let prepared = AggregateMaintenanceContract::from_validated_binding(
            &selected,
            ordinary,
            &arguments,
            result,
            false,
            DecimalOverflowPolicy::ReportError,
        );
        let restored = AggregateMaintenanceContract::from_frozen(
            catalog,
            ordinary,
            request,
            result,
            false,
            DecimalOverflowPolicy::ReportError,
            &Control,
        );
        match &restored {
            Ok(value) => assert_eq!(prepared.unwrap(), *value),
            Err(AggregateMaintenancePreparationError::FrozenCallMismatch) => assert!(matches!(
                prepared,
                Err(AggregateMaintenancePreparationError::FrozenCallMismatch)
            )),
            Err(other) => panic!("unexpected restoration failure: {other:?}"),
        }
        restored
    };
    assert_eq!(restore(bound.ordinary(), bound.result()).unwrap(), bound);
    let required_result = FunctionValueType::new(DataType::Int64, false);
    assert!(matches!(
        restore(bound.ordinary(), &required_result),
        Err(AggregateMaintenancePreparationError::FrozenCallMismatch)
    ));
    let mut old = bound.ordinary().clone();
    old.state_format = AggregateStateFormatIdentity::try_new("novarocks/sum/state-v1").unwrap();
    assert!(matches!(
        restore(&old, bound.result()),
        Err(AggregateMaintenancePreparationError::FrozenCallMismatch)
    ));
}

#[test]
fn t_side_excess_retraction_precedes_group_retirement() {
    let values = Arc::new(Int64Array::from(vec![30, 7])) as ArrayRef;
    let amount = value(&values, 0);
    let distinct_amount = value(&values, 1);
    for (name, visible) in [
        ("count", AggregateNumericResult::Count(1)),
        ("sum", AggregateNumericResult::BigInt(Some(30))),
    ] {
        let owner = contract(
            name,
            Some(DataType::Int64),
            false,
            DecimalOverflowPolicy::ReportError,
        );
        let mut seed = owner.numeric_delta().unwrap();
        seed.add(Some(amount), 1, &Control).unwrap();
        let old = seed
            .apply(owner.numeric_empty_state().unwrap(), 0, 1)
            .unwrap();
        let mut signed = owner.numeric_delta().unwrap();
        signed.add(Some(amount), -2, &Control).unwrap();
        signed.add(Some(distinct_amount), 1, &Control).unwrap();
        // The proposed 1 + 1 - 2 == 0 group count could retire the group.
        // The original arithmetic must verify both old withdrawals first.
        assert_eq!(
            signed.apply(old, 1, 0),
            Err(AggregateMaintenanceError::Inconsistent(
                AggregateStateInconsistency::ExcessRetraction {
                    required: 2,
                    available: 1
                },
            )),
            "{name} must retain the proved excess retraction"
        );
        assert_eq!(owner.finish_numeric(old, 1).unwrap(), visible);
    }
}

mod row_extrema;
