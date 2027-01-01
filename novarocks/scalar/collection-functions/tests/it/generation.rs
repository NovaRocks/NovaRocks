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

use super::{catalogue, kernels, prepare};
use arrow_array::{
    Array, ArrayRef, Date32Array, Int32Array, Int64Array, ListArray, TimestampMicrosecondArray,
    builder::FixedSizeBinaryBuilder, new_null_array,
};
use arrow_buffer::OffsetBuffer;
use arrow_schema::{DataType, Field};
use novarocks_failure_types::{FailureProjection, RepresentationBoundary};
use novarocks_functions::testkit::checked_evaluation::CheckedScalar;
use novarocks_functions::{
    ConstantPolicy, ConstantPool, DataFailureReason, EvaluatedArgument, FunctionArgument,
    FunctionArgumentType, FunctionBindingError, FunctionResultType, FunctionValueType as Ty,
    KernelFailure, ScalarEvaluationInstance, Selection,
    authoring::{FunctionNullBehavior, row::kernel_reason::INVALID_FUNCTION_ARGUMENT},
    temporal_value::date_epoch_day,
    testkit::{
        BoundCall, CallBinding, CallCase, CompileRecorder, CountingAllocator, EvaluationRecorder,
        PreparedCallPair,
        scalar::{
            ExpectedRow::{self, SqlNull, Value},
            ScalarCase, check_scalar,
        },
    },
};
use novarocks_scalar_types::{
    CompilePhase,
    IntervalField::{self, *},
    IntervalQualifier, PICOS_PER_DAY, PICOS_PER_SECOND, TemporalCarrier, TemporalMicros,
    TemporalPrecision, TemporalType as T, TemporalValue as V, ValueKind, ValueLayout, ValueTypeRef,
    ValueTypeStorageLifetime,
};
use std::sync::Arc;

const SIGNATURES: [(&str, &str); 7] = [
    ("bigint, bigint", "array(bigint)"),
    ("bigint, bigint, bigint", "array(bigint)"),
    ("date, date", "array(date)"),
    ("date, date, interval day(q) to second(r)", "array(date)"),
    ("date, date, interval year(q) to month", "array(date)"),
    (
        "timestamp(p), timestamp(p), interval day(q) to second(r)",
        "array(timestamp(max(p,r)))",
    ),
    (
        "timestamp(p), timestamp(p), interval year(q) to month",
        "array(timestamp(p))",
    ),
];

fn typed(kind: ValueKind, carrier: DataType, nullable: bool) -> Ty {
    let storage = ValueTypeStorageLifetime::pure();
    let value = ValueTypeRef::try_new(kind, nullable, storage.clone()).unwrap();
    Ty::try_from_value(value, ValueLayout::try_new(&carrier, storage).unwrap()).unwrap()
}

fn temporal(ty: T, nullable: bool) -> Ty {
    typed(ValueKind::Temporal(ty), ty.carrier(), nullable)
}

fn stamp(p: u8) -> T {
    T::Timestamp(TemporalPrecision::new(p).unwrap())
}

fn interval(start: IntervalField, end: IntervalField, precision: u8) -> T {
    T::Interval(
        IntervalQualifier::new(start, end, 4, TemporalPrecision::new(precision).unwrap()).unwrap(),
    )
}

fn list(item: &Ty, nullable: bool) -> Ty {
    typed(
        ValueKind::List(item.value_type().clone()),
        DataType::List(Arc::new(Field::new(
            "item",
            item.data_type().clone(),
            item.nullable(),
        ))),
        nullable,
    )
}

fn arguments(types: &[Ty]) -> Vec<FunctionArgument> {
    types
        .iter()
        .map(|ty| FunctionArgument::Value {
            value_type: ty.clone(),
            constant: None,
        })
        .collect()
}

fn bind(types: &[Ty]) -> Result<BoundCall, FunctionBindingError> {
    CallCase::scalar(
        "sequence",
        catalogue(),
        CallBinding::User("sequence"),
        &arguments(types),
    )
    .bind(&CompileRecorder::new(None))
}

fn assert_prepared(pair: &PreparedCallPair, types: &[Ty], result: &Ty, signature: &str) {
    let bound = pair.bound();
    let public = catalogue()
        .public_function_overloads()
        .find(|row| row.overload_id == &bound.selected.overload)
        .unwrap();
    assert_eq!(public.argument_types, signature);
    assert_eq!(
        bound.selected.result_type,
        FunctionResultType::Scalar(result.clone())
    );
    assert_eq!(
        &*bound.selected.argument_types,
        types
            .iter()
            .cloned()
            .map(FunctionArgumentType::Value)
            .collect::<Vec<_>>()
    );
    for kernel in kernels(pair) {
        assert!(kernel.permits_selected_row_reuse());
        assert!((0..types.len()).all(|i| kernel.supports_scalar_broadcast(i)));
    }
}

// Replay with the formal types, as emitted by the expression layer after coercion.
fn replay(bound: BoundCall, types: &[Ty], result: &Ty, index: usize) -> PreparedCallPair {
    let args = arguments(types);
    let binding = CallBinding::Exact {
        function: &bound.function_id,
        overload: &bound.selected.overload,
    };
    let mut call = CallCase::scalar("sequence", catalogue(), binding, &args);
    call.request.expected_result_type = Some(result);
    let control = CompileRecorder::new(None);
    let exact = call.bind(&control).unwrap();
    assert_eq!(exact.selected, bound.selected);
    let fresh = call.prepare_fresh(&exact, &control).unwrap();
    let frozen = call
        .prepare_frozen(&exact, fresh.call_contract().effects(), &control)
        .unwrap();
    let pair = PreparedCallPair::try_new(exact, fresh, frozen).unwrap();
    assert_prepared(&pair, types, result, SIGNATURES[index].0);
    pair
}

#[test]
fn public_ranges_keep_all_four_interval_qualifiers_through_replay() {
    let rows = catalogue()
        .public_function_overloads()
        .filter(|row| row.name == "sequence")
        .collect::<Vec<_>>();
    assert_eq!(rows.len(), SIGNATURES.len());
    for (args, result) in SIGNATURES {
        assert!(
            rows.iter()
                .any(|row| (row.argument_types, row.return_type) == (args, result))
        );
    }
    let repeat = catalogue()
        .public_function_overloads()
        .find(|row| row.name == "repeat")
        .unwrap();
    assert_eq!(
        (repeat.argument_types, repeat.return_type),
        ("T, bigint", "array(T)")
    );

    for (base, endpoint) in [
        (3, Ty::new(DataType::Date32, false)),
        (5, temporal(stamp(3), false)),
    ] {
        for (offset, ty, nullable) in [
            (0, interval(Day, Day, 0), false),
            (1, interval(Month, Month, 0), false),
            (0, interval(Day, Second, 6), true),
            (1, interval(Year, Month, 0), true),
        ] {
            let types = [endpoint.clone(), endpoint.clone(), temporal(ty, nullable)];
            let item = if base == 5 && offset == 0 && nullable {
                temporal(stamp(6), false)
            } else {
                endpoint.clone()
            };
            let pair = replay(
                bind(&types).unwrap(),
                &types,
                &list(&item, nullable),
                base + offset,
            );
            if nullable {
                assert_null_step(&pair);
            }
        }
    }
}

fn assert_null_step(pair: &PreparedCallPair) {
    for kernel in kernels(pair) {
        let types = kernel.contract().value_argument_types().collect::<Vec<_>>();
        let endpoint: ArrayRef = match types[0].value_type().temporal() {
            Some(ty) => times(ty, &[Some(timestamp(0))]),
            None => Arc::new(Date32Array::from(vec![0])),
        };
        let step = new_null_array(types[2].data_type(), 1);
        let args = [
            EvaluatedArgument::Scalar(&endpoint),
            EvaluatedArgument::Scalar(&endpoint),
            EvaluatedArgument::Scalar(&step),
        ];
        let mut engine = ScalarEvaluationInstance::instantiate_with_allocator(
            kernel,
            Some(Arc::new(CountingAllocator::new(usize::MAX))),
        )
        .unwrap();
        let result = engine
            .evaluate_checked(
                Selection::all(1),
                &args,
                &EvaluationRecorder::new(false, None),
            )
            .unwrap();
        assert!(result.errors().is_empty());
        assert!(result.values().is_null(0));
    }
}

#[test]
fn untyped_steps_distinguish_ambiguous_and_identical_return_types() {
    let unknown = Ty::new(DataType::Null, true);
    for p in [3, 5] {
        let t = temporal(stamp(p), false);
        let FunctionBindingError::AmbiguousOverload { candidates, .. } =
            bind(&[t.clone(), t, unknown.clone()]).unwrap_err()
        else {
            panic!("expected two timestamp candidates")
        };
        assert_eq!(candidates.len(), 2);
        for digits in [p, 6] {
            assert!(
                candidates
                    .iter()
                    .any(|s| s.ends_with(&format!("array(timestamp({digits}))")))
            );
        }
    }
    for (left, right) in [(5, 6), (6, 5), (6, 6), (7, 7), (9, 9), (12, 12), (0, 0)] {
        let (a, b, base) = if left == 0 {
            let date = Ty::new(DataType::Date32, false);
            (date.clone(), date, 3)
        } else {
            (
                temporal(stamp(left), false),
                temporal(stamp(right), false),
                5,
            )
        };
        let bound = bind(&[a.clone(), b.clone(), unknown.clone()]).unwrap();
        let item = if left >= right { a } else { b };
        let FunctionArgumentType::Value(step) = &bound.selected.argument_types[2] else {
            panic!("expected a step")
        };
        let Some(T::Interval(q)) = step.value_type().temporal() else {
            panic!("expected interval")
        };
        let (first, last, digits, index) = if q.is_year_month() {
            (Year, Month, 0, base + 1)
        } else {
            (Day, Second, 6, base)
        };
        let target = T::Interval(
            IntervalQualifier::new(
                first,
                last,
                first.max_leading_precision(),
                TemporalPrecision::new(digits).unwrap(),
            )
            .unwrap(),
        );
        let types = [item.clone(), item.clone(), temporal(target, true)];
        let pair = replay(bound, &types, &list(&item, true), index);
        assert_null_step(&pair);
    }
    for count in [2, 3] {
        assert!(matches!(
            bind(&vec![unknown.clone(); count]),
            Err(FunctionBindingError::AmbiguousOverload { .. })
        ));
    }
}

#[test]
fn date_endpoints_take_the_known_timestamp_precision_in_both_orders() {
    let month = temporal(interval(Month, Month, 0), false);
    for p in 0..=2 {
        let endpoint = temporal(stamp(p), false);
        for pos in [0, 1] {
            let formal = [endpoint.clone(), endpoint.clone(), month.clone()];
            let mut actual = formal.clone();
            actual[pos] = Ty::new(DataType::Date32, false);
            replay(bind(&actual).unwrap(), &formal, &list(&endpoint, false), 6);
        }
    }
}

#[test]
fn only_a_leading_unknown_endpoint_contributes_the_default_timestamp_precision() {
    let month = temporal(interval(Month, Month, 0), false);
    for (p, leading) in [(0, 3), (3, 3), (6, 6), (9, 9)] {
        for (pos, common) in [(0, leading), (1, p)] {
            let known = temporal(stamp(p), false);
            let mut actual = [known.clone(), known, month.clone()];
            actual[pos] = Ty::new(DataType::Null, true);
            let endpoint = temporal(stamp(common), false);
            let mut formal = [endpoint.clone(), endpoint.clone(), month.clone()];
            formal[pos] = endpoint.with_nullable(true).unwrap();
            replay(bind(&actual).unwrap(), &formal, &list(&endpoint, true), 6);
        }
    }
}

#[test]
fn two_unknown_endpoints_prefer_the_date_range() {
    let month = temporal(interval(Month, Month, 0), false);
    let unknown = Ty::new(DataType::Null, true);
    let endpoint = Ty::new(DataType::Date32, true);
    replay(
        bind(&[unknown.clone(), unknown, month.clone()]).unwrap(),
        &[endpoint.clone(), endpoint, month],
        &list(&Ty::new(DataType::Date32, false), true),
        4,
    );
}

#[test]
fn mixed_date_endpoints_convert_before_the_month_step_in_both_orders() {
    use novarocks_functions::{
        temporal_cast::{Facts, Input, Output, Pair},
        temporal_value::LiteralError,
    };

    let date = Ty::new(DataType::Date32, false);
    let t = temporal(stamp(0), false);
    let step = temporal(interval(Month, Month, 0), false);
    let hour = i128::from(PICOS_PER_SECOND) * 3600;
    for pos in [0, 1] {
        let formal = [t.clone(), t.clone(), step.clone()];
        let mut actual = formal.clone();
        actual[pos] = date.clone();
        let bound = bind(&actual).unwrap();
        let FunctionArgumentType::Value(target) = &bound.selected.argument_types[pos] else {
            panic!("expected a converted endpoint")
        };
        let cast = Pair::bind(&date, target).unwrap();
        assert!(matches!(
            cast.convert(Input::Date(i32::MAX), Facts::default()),
            Err(LiteralError::DateMidnightOverflow)
        ));
        let Output::Temporal(midnight) = cast.convert(Input::Date(0), Facts::default()).unwrap()
        else {
            panic!("expected midnight")
        };
        assert_eq!(midnight, timestamp(0));
        let pair = replay(bound, &formal, &list(&t, false), 6);
        let mut endpoints = [timestamp(hour); 2];
        endpoints[pos] = midnight;
        let [start, stop] = endpoints.map(|value| times(stamp(0), &[Some(value)]));
        let months: ArrayRef = Arc::new(Int32Array::from(vec![if pos == 0 { 1 } else { -1 }]));
        let args = [&start, &stop, &months].map(EvaluatedArgument::Column);
        for kernel in kernels(&pair) {
            let mut engine = ScalarEvaluationInstance::instantiate_with_allocator(
                kernel,
                Some(Arc::new(CountingAllocator::new(usize::MAX))),
            )
            .unwrap();
            let rows = engine
                .evaluate_checked(
                    Selection::all(1),
                    &args,
                    &EvaluationRecorder::new(false, None),
                )
                .unwrap();
            assert!(rows.errors().is_empty());
            let lists = rows.values().as_any().downcast_ref::<ListArray>().unwrap();
            assert_eq!(lists.value(0).to_data(), start.to_data());
        }
    }
}

fn timestamp(picos: i128) -> V {
    V::Timestamp(TemporalMicros::from_picos(picos).unwrap())
}

fn duration(picos: i64) -> V {
    V::IntervalDayTime(TemporalMicros::from_picos(i128::from(picos)).unwrap())
}

fn times(ty: T, values: &[Option<V>]) -> ArrayRef {
    let carriers = values.iter().map(|v| v.map(|v| v.to_carrier(ty).unwrap()));
    match ty.carrier() {
        DataType::Int64 => Arc::new(Int64Array::from_iter(carriers.map(|v| {
            v.map(|x| {
                let TemporalCarrier::I64(n) = x else {
                    panic!("expected interval")
                };
                n
            })
        }))),
        DataType::Int32 => Arc::new(Int32Array::from_iter(carriers.map(|v| {
            v.map(|x| {
                let TemporalCarrier::I32(n) = x else {
                    panic!("expected month")
                };
                n
            })
        }))),
        DataType::Timestamp(_, _) => {
            Arc::new(TimestampMicrosecondArray::from_iter(carriers.map(|v| {
                v.map(|x| {
                    let TemporalCarrier::TimestampMicros(n) = x else {
                        panic!("expected short timestamp")
                    };
                    n
                })
            })))
        }
        DataType::FixedSizeBinary(width) => {
            let mut builder = FixedSizeBinaryBuilder::new(width);
            for v in carriers {
                match v {
                    Some(TemporalCarrier::Wide(bytes)) => builder.append_value(bytes).unwrap(),
                    Some(_) => panic!("expected picosecond carrier"),
                    None => builder.append_null(),
                }
            }
            Arc::new(builder.finish())
        }
        other => panic!("unexpected time type {other:?}"),
    }
}

fn error(message: &'static str) -> ExpectedRow<'static> {
    ExpectedRow::RowError {
        reason: DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT),
        message,
        public_diagnostic: None,
    }
}

const DIRECTION: &str = "sequence stop value must follow the direction of step";
const ZERO: &str = "step must not be zero";
const LIMIT: &str = "result of sequence function must not have more than 10000 entries";
const REPEAT_LIMIT: &str = "count argument of repeat function must be less than or equal to 100000";

fn check(
    name: &str,
    signature: &str,
    types: &[Ty],
    columns: &[ArrayRef],
    item: &Ty,
    offsets: &[i32],
    children: ArrayRef,
    rows: &[ExpectedRow<'_>],
) {
    let args = arguments(types);
    let call = CallCase::scalar(name, catalogue(), CallBinding::User(name), &args);
    let runtime = columns
        .iter()
        .map(EvaluatedArgument::Column)
        .collect::<Vec<_>>();
    let result = list(item, true);
    let DataType::List(field) = result.data_type() else {
        panic!("list expected")
    };
    let expected: ArrayRef = Arc::new(ListArray::new(
        field.clone(),
        OffsetBuffer::new(offsets.to_vec().into()),
        children,
        None,
    ));
    let case = ScalarCase::new(call, rows.len(), &runtime, &result, Some(&expected), rows);
    let report = check_scalar(&case).unwrap();
    assert!(report.skipped.is_empty());
    assert_prepared(&report.pair, types, &result, signature);
    let null_behavior = if name == "repeat" {
        FunctionNullBehavior::StrictPositions(Box::new([1]))
    } else {
        FunctionNullBehavior::Strict
    };
    assert_eq!(report.pair.call_effects().null_behavior, null_behavior);
    let exact = CallBinding::Exact {
        function: &report.pair.bound().function_id,
        overload: &report.pair.bound().selected.overload,
    };
    let call = CallCase::scalar(name, catalogue(), exact, &args);
    assert_eq!(
        call.bind(&CompileRecorder::new(None)).unwrap().selected,
        report.pair.bound().selected
    );
}

fn integers(values: &[i64]) -> ArrayRef {
    Arc::new(Int64Array::from(values.to_vec()))
}

fn dates(values: &[i32]) -> ArrayRef {
    Arc::new(Date32Array::from(values.to_vec()))
}

fn stamps(ty: T, picos: &[i128]) -> ArrayRef {
    times(
        ty,
        &picos
            .iter()
            .map(|&t| Some(timestamp(t)))
            .collect::<Vec<_>>(),
    )
}

#[test]
fn integer_sequences_use_wide_distances_and_validate_equal_endpoints() {
    let ty = Ty::new(DataType::Int64, true);
    let item = Ty::new(DataType::Int64, false);
    check(
        "sequence",
        SIGNATURES[0].0,
        &[ty.clone(), ty.clone()],
        &[
            Arc::new(Int64Array::from(vec![
                Some(3),
                Some(2),
                Some(1),
                None,
                Some(i64::MIN),
            ])),
            integers(&[1, 2, 3, 0, i64::MAX]),
        ],
        &item,
        &[0, 3, 4, 7, 7, 7],
        integers(&[3, 2, 1, 2, 1, 2, 3]),
        &[Value, Value, Value, SqlNull, error(LIMIT)],
    );
    let (lo, hi) = (i64::MIN, i64::MAX);
    check(
        "sequence",
        SIGNATURES[1].0,
        &[ty.clone(), ty.clone(), ty],
        &[
            integers(&[lo, hi, 1, 1, 1, 1, 0, lo]),
            integers(&[hi, lo, 1, 1, 2, 0, 10_000, hi]),
            integers(&[hi, lo, -1, 0, -1, 1, 1, 1]),
        ],
        &item,
        &[0, 3, 5, 6, 6, 6, 6, 6, 6],
        integers(&[lo, -1, hi - 1, hi, -1, 1]),
        &[
            Value,
            Value,
            Value,
            error(ZERO),
            error(DIRECTION),
            error(DIRECTION),
            error(LIMIT),
            error(LIMIT),
        ],
    );
}

#[test]
fn date_steps_require_whole_days_and_months_keep_the_original_anchor() {
    let ty = Ty::new(DataType::Date32, true);
    let item = Ty::new(DataType::Date32, false);
    check(
        "sequence",
        SIGNATURES[2].0,
        &[ty.clone(), ty.clone()],
        &[dates(&[1, 0, -1, i32::MIN]), dates(&[-1, 0, 1, i32::MAX])],
        &item,
        &[0, 3, 4, 7, 7],
        dates(&[1, 0, -1, 0, -1, 0, 1]),
        &[Value, Value, Value, error(LIMIT)],
    );
    let dt = interval(Day, Second, 6);
    let steps = times(
        dt,
        &[
            Some(duration(PICOS_PER_DAY)),
            Some(duration(-PICOS_PER_DAY)),
            Some(duration(1_000_000)),
            Some(duration(0)),
            None,
        ],
    );
    check(
        "sequence",
        SIGNATURES[3].0,
        &[ty.clone(), ty.clone(), temporal(dt, true)],
        &[dates(&[0, 0, 0, 0, 0]), dates(&[2, -1, 1, 1, 1]), steps],
        &item,
        &[0, 3, 5, 5, 5, 5],
        dates(&[0, 1, 2, 0, -1]),
        &[
            Value,
            Value,
            error("sequence step must be a day interval if start and end values are dates"),
            error(ZERO),
            SqlNull,
        ],
    );
    let day = |m, d| date_epoch_day(2025, m, d).unwrap();
    let (jan, feb, mar, apr) = (day(1, 31), day(2, 28), day(3, 31), day(4, 30));
    let month = interval(Month, Month, 0);
    check(
        "sequence",
        SIGNATURES[4].0,
        &[ty.clone(), ty, temporal(month, true)],
        &[
            dates(&[jan, jan, jan, jan, apr]),
            dates(&[apr, mar, jan, apr, jan]),
            Arc::new(Int32Array::from(vec![1, 2, -1, -1, 1])),
        ],
        &item,
        &[0, 4, 6, 7, 7, 7],
        dates(&[jan, feb, mar, apr, jan, mar, jan]),
        &[Value, Value, Value, error(DIRECTION), error(DIRECTION)],
    );
}

#[test]
fn timestamp_steps_cross_the_epoch_and_preserve_picosecond_direction() {
    let t = stamp(12);
    let dt = interval(Second, Second, 12);
    let month = interval(Month, Month, 0);
    let ty = temporal(t, true);
    let item = temporal(t, false);
    let steps = times(
        dt,
        &[
            Some(duration(1)),
            Some(duration(-1)),
            Some(duration(1)),
            Some(duration(0)),
            None,
        ],
    );
    check(
        "sequence",
        SIGNATURES[5].0,
        &[ty.clone(), ty.clone(), temporal(dt, true)],
        &[
            stamps(t, &[-1, 1, 1, 1, 1]),
            stamps(t, &[1, -1, 0, 1, 1]),
            steps,
        ],
        &item,
        &[0, 3, 6, 6, 6, 6],
        stamps(t, &[-1, 0, 1, 1, 0, -1]),
        &[Value, Value, error(DIRECTION), error(ZERO), SqlNull],
    );
    let march = i128::from(PICOS_PER_DAY) * 59 + 1;
    let february = i128::from(PICOS_PER_DAY) * 31 + 1;
    check(
        "sequence",
        SIGNATURES[6].0,
        &[ty.clone(), ty, temporal(month, true)],
        &[
            stamps(t, &[0, 1, 1, 0, 1, 1]),
            stamps(t, &[1, 0, 1, 1, 0, march]),
            Arc::new(Int32Array::from(vec![1, -1, -1, -1, 1, 1])),
        ],
        &item,
        &[0, 1, 2, 3, 3, 3, 6],
        stamps(t, &[0, 1, 1, 1, february, march]),
        &[
            Value,
            Value,
            Value,
            error(DIRECTION),
            error(DIRECTION),
            Value,
        ],
    );
}

#[test]
fn repeat_counts_null_children_and_keeps_zero_distinct_from_sql_null() {
    let ty = Ty::new(DataType::Int64, true);
    let values = Int64Array::from(vec![
        Some(99),
        None,
        None,
        Some(7),
        Some(8),
        Some(9),
        Some(1),
    ])
    .slice(1, 6);
    check(
        "repeat",
        "T, bigint",
        &[ty.clone(), ty.clone()],
        &[
            Arc::new(values),
            Arc::new(Int64Array::from(vec![
                Some(2),
                Some(0),
                Some(3),
                None,
                Some(-1),
                Some(100_001),
            ])),
        ],
        &ty,
        &[0, 2, 2, 5, 5, 5, 5],
        Arc::new(Int64Array::from(vec![
            None,
            None,
            Some(7),
            Some(7),
            Some(7),
        ])),
        &[
            Value,
            Value,
            Value,
            SqlNull,
            error("count argument of repeat function must be greater than or equal to 0"),
            error(REPEAT_LIMIT),
        ],
    );
    let types = [ty.clone(), Ty::new(DataType::Int64, false)];
    let pair = prepare("repeat", &types);
    assert_prepared(&pair, &types, &list(&ty, false), "T, bigint");
}

#[test]
fn repeat_sparse_errors_and_aggregate_extent_precede_expansion() {
    let ty = Ty::new(DataType::Int64, true);
    let pair = prepare("repeat", &[ty.clone(), ty]);
    let value: ArrayRef = Arc::new(Int64Array::from(vec![None]));
    let counts: ArrayRef = Arc::new(Int64Array::from(vec![
        Some(-1),
        Some(2),
        None,
        Some(100_001),
    ]));
    let count = integers(&[100_000]);
    for kernel in kernels(&pair) {
        let host = Arc::new(CountingAllocator::new(8 * 1024 * 1024));
        let control = EvaluationRecorder::new(false, None);
        {
            let mut engine = ScalarEvaluationInstance::instantiate_with_allocator(
                kernel.clone(),
                Some(host.clone()),
            )
            .unwrap();
            let args = [
                EvaluatedArgument::Scalar(&value),
                EvaluatedArgument::Column(&counts),
            ];
            let result = engine
                .evaluate_checked(
                    Selection::try_sparse(4, &[1, 2, 3]).unwrap(),
                    &args,
                    &control,
                )
                .unwrap();
            let lists = result
                .values()
                .as_any()
                .downcast_ref::<ListArray>()
                .unwrap();
            assert_eq!(lists.value(0).len(), 2);
            assert_eq!(lists.value(0).null_count(), 2);
            assert!(lists.is_null(1) && lists.is_null(2));
            assert_eq!(result.errors().len(), 1);
            assert_eq!(result.errors()[0].selected_ordinal(), 2);
            assert_eq!(
                result.errors()[0].reason(),
                DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT)
            );
        }
        assert_eq!(host.outstanding(), 0);
        {
            let mut engine =
                ScalarEvaluationInstance::instantiate_with_allocator(kernel, Some(host.clone()))
                    .unwrap();
            let args = [
                EvaluatedArgument::Scalar(&value),
                EvaluatedArgument::Scalar(&count),
            ];
            let result = engine
                .evaluate_checked(Selection::all(1), &args, &control)
                .unwrap();
            let lists = result
                .values()
                .as_any()
                .downcast_ref::<ListArray>()
                .unwrap();
            assert_eq!(lists.value_length(0), 100_000);
            assert_eq!(lists.values().null_count(), 100_000);
            drop(result);
            let cause = engine
                .evaluate(Selection::all(21_475), &args, &control)
                .unwrap_err();
            let detail = cause.failure_fact().representation().unwrap();
            assert_eq!(detail.boundary, RepresentationBoundary::SingleOutput);
            assert_eq!(detail.required, Some(2_147_500_000));
            assert_eq!(detail.extent_limit, Some(i32::MAX as u64));
        }
        assert_eq!(host.outstanding(), 0);
    }
}

#[test]
fn sequence_uses_the_nonzero_constant_ordinal_at_the_inclusive_limit() {
    let ty = Ty::new(DataType::Int64, false);
    let pair = prepare("sequence", &[ty.clone(), ty.clone(), ty.clone()]);
    let pool = ConstantPool::try_new(
        Arc::new(ty.try_to_field("step").unwrap()),
        ty,
        integers(&[0, 1]).to_data(),
        ConstantPolicy {
            max_rows: 2,
            max_array_nodes: 1,
            max_logical_elements: 2,
            max_retained_buffer_bytes: 64,
            max_type_depth: 4,
            max_type_nodes: 4,
            max_dictionary_depth: 0,
            max_metadata_bytes: 256,
            max_library_validation_work: 65_536,
            max_library_validation_bytes: 8192,
        },
        CompilePhase::Validate,
        &CompileRecorder::new(None),
    )
    .unwrap();
    let step = pool.value(1).unwrap();
    let start = integers(&[0]);
    let stop = integers(&[9_999]);
    let args = [
        EvaluatedArgument::Scalar(&start),
        EvaluatedArgument::Scalar(&stop),
        EvaluatedArgument::Constant(&step),
    ];
    for kernel in kernels(&pair) {
        let mut engine = ScalarEvaluationInstance::instantiate_with_allocator(
            kernel,
            Some(Arc::new(CountingAllocator::new(usize::MAX))),
        )
        .unwrap();
        let rows = engine
            .evaluate_checked(
                Selection::all(1),
                &args,
                &EvaluationRecorder::new(false, None),
            )
            .unwrap();
        assert!(rows.errors().is_empty());
        let lists = rows.values().as_any().downcast_ref::<ListArray>().unwrap();
        assert_eq!(lists.value_length(0), 10_000);
        assert_eq!(
            lists.values().to_data(),
            Int64Array::from_iter_values(0..10_000).to_data()
        );
    }
}

#[test]
fn whole_second_endpoints_widen_for_a_picosecond_step_and_propagate_host_refusal() {
    let t = stamp(0);
    let dt = interval(Second, Second, 12);
    let types = [temporal(t, false), temporal(t, false), temporal(dt, false)];
    let pair = replay(
        bind(&types).unwrap(),
        &types,
        &list(&temporal(stamp(12), false), false),
        5,
    );
    let second = i128::from(PICOS_PER_SECOND);
    let start = stamps(t, &[-second]);
    let stop = stamps(t, &[second]);
    let step = times(dt, &[Some(duration(PICOS_PER_SECOND - 1))]);
    let args = [
        EvaluatedArgument::Scalar(&start),
        EvaluatedArgument::Scalar(&stop),
        EvaluatedArgument::Column(&step),
    ];
    for kernel in kernels(&pair) {
        for limit in [usize::MAX, 0] {
            let host = Arc::new(CountingAllocator::new(limit));
            {
                let mut engine = ScalarEvaluationInstance::instantiate_with_allocator(
                    kernel.clone(),
                    Some(host.clone()),
                )
                .unwrap();
                let result = engine.evaluate_checked(
                    Selection::all(1),
                    &args,
                    &EvaluationRecorder::new(false, None),
                );
                if limit == 0 {
                    assert_eq!(result.unwrap_err(), KernelFailure::ResourceExhausted);
                } else {
                    let rows = result.unwrap();
                    assert!(rows.errors().is_empty());
                    let lists = rows.values().as_any().downcast_ref::<ListArray>().unwrap();
                    assert_eq!(
                        lists.value(0).to_data(),
                        stamps(stamp(12), &[-second, -1, second - 2]).to_data()
                    );
                }
            }
            assert_eq!(host.outstanding(), 0);
        }
    }
}
