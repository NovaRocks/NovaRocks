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

//! Checked scalar sequence and repeat. Expansion belongs to the array writer.

use crate::Profile;
use novarocks_functions::{
    DataFailureReason, EngineFunctionCatalogBuilder, FunctionBindingRequest, FunctionCatalogError,
    FunctionIntrinsicRowError::MayRaise,
    FunctionVisibility::Public,
    KernelDiagnostic, KernelFailure, RowDataError, ScalarCallContract,
    authoring::{
        FunctionNullBehavior, IntervalPattern, PICOS_PER_DAY, PureCompileControl, ScalarResultType,
        Signature, TemporalMicros, TemporalType, TemporalValue, TypePath, TypeSpec, ValueKind,
        row::{
            Array, BigInt, Date, Integer, Nested, NestedWriter, RowFailure, RowFunction, RowInputs,
            RowResult, RowWork, SeriesValue, Temporal, kernel_reason::INVALID_FUNCTION_ARGUMENT,
        },
    },
    date_shift::{self, Unit},
    temporal_arithmetic::Value,
};

// Trino scalar limits (ADR-0266), independent of the sequence table function.
const MAX_REPEAT: i64 = 100_000;
const MAX_SEQUENCE: i128 = 10_000;

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    for (name, operation) in [
        ("combinations", Expand::Combinations),
        ("ngrams", Expand::Ngrams),
    ] {
        let profile = Profile::new(name)?;
        let array = TypeSpec::List(Box::new(TypeSpec::Any("T")));
        let signature = Signature::new(
            vec![array.clone(), TypeSpec::Int32],
            TypeSpec::List(Box::new(array)),
        )
        .with_direct_array_input(0);
        let mut overload = profile.row(signature, MayRaise, operation);
        overload.result_type = Some(|_, _, _| {
            Ok(ScalarResultType::Array {
                element: TypePath::new(0, &[]),
                nullable: true,
            })
        });
        profile.install(builder, Public, vec![overload])?;
    }

    let sequence = Profile::new("sequence")?;
    let day = Some(TypeSpec::Interval(IntervalPattern::DayTimeStep, "q"));
    let month = Some(TypeSpec::Interval(IntervalPattern::YearMonthStep, "q"));
    let stamp = TypeSpec::Timestamp("p");
    let range = Signature::array_range;
    let mut ranges = vec![
        sequence.row(range(TypeSpec::Int64, None), MayRaise, Integers),
        sequence.row(
            range(TypeSpec::Int64, Some(TypeSpec::Int64)),
            MayRaise,
            IntegerStep,
        ),
        sequence.row(range(TypeSpec::Date, None), MayRaise, Dates),
        sequence.row(range(TypeSpec::Date, day.clone()), MayRaise, DayStep),
        sequence.row(
            range(TypeSpec::Date, month.clone()),
            MayRaise,
            DateMonthStep,
        ),
        sequence.row(range(stamp.clone(), day), MayRaise, TimeStep),
        sequence.row(range(stamp, month), MayRaise, TimestampMonthStep),
    ];
    for row in &mut ranges {
        // The range signature derives both root and item nullability.
        row.result_type = None;
    }
    sequence.install(builder, Public, ranges)?;

    let repeat = Profile::new("repeat")?;
    let item = TypeSpec::Any("T");
    let mut row = repeat.row(
        Signature::new(
            vec![item.clone(), TypeSpec::Int64],
            TypeSpec::List(Box::new(item)),
        ),
        MayRaise,
        Repeat,
    );
    row.effects.null_behavior = FunctionNullBehavior::StrictPositions(Box::new([1]));
    row.result_type = Some(|args, _, _| {
        Ok(ScalarResultType::Declared {
            nullable: args[1].nullable(),
        })
    });
    repeat.install(builder, Public, vec![row])
}

fn invalid(message: &'static str) -> RowFailure {
    RowFailure::Data(RowDataError::with_static_reason(
        0,
        DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT),
        message,
    ))
}

fn internal(message: &'static str) -> KernelFailure {
    KernelFailure::Internal(KernelDiagnostic::new(message))
}

type Output<'row, 'control> = NestedWriter<'row, 'control, Array<Nested>>;

// Bind each fixed argument tuple once per batch. The framework invokes these
// bodies after applying the strict positions declared on the overload.
macro_rules! generator {
    ($name:ident, $inputs:ty, |$pattern:pat_param, $ty:pat_param, $out:ident| $body:block) => {
        struct $name;
        impl RowFunction for $name {
            type Inputs = $inputs;
            type Output = Array<Nested>;
            type State = Option<TemporalType>;

            fn prepare(
                &self,
                contract: &ScalarCallContract,
                _: FunctionBindingRequest<'_>,
                _: &dyn PureCompileControl,
            ) -> Result<Self::State, KernelFailure> {
                let ValueKind::List(item) = contract.result_type().value_type().kind() else {
                    return Err(internal("array generator requires a list result"));
                };
                Ok(item.temporal())
            }

            fn evaluate<'batch, 'row, 'control: 'row>(
                &self,
                &$ty: &Self::State,
                args: <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
                $out: &mut Output<'row, 'control>,
                _: &'row RowWork<'control>,
            ) -> Result<RowResult<()>, RowFailure> {
                let $pattern = args else {
                    return Err(internal("array generator received an invalid strict argument").into());
                };
                $body
                Ok(RowResult::Value(()))
            }
        }
    }
}

generator!(Repeat, (Nested, BigInt), |(item, Some(count)), _, out| {
    if count < 0 {
        return Err(invalid(
            "count argument of repeat function must be greater than or equal to 0",
        ));
    }
    if count > MAX_REPEAT {
        return Err(invalid(
            "count argument of repeat function must be less than or equal to 100000",
        ));
    }
    out.repeat(item, count as usize)?;
});

generator!(
    Integers,
    (BigInt, BigInt),
    |(Some(start), Some(stop)), _, out| {
        let step = if start <= stop { 1 } else { -1 };
        linear(
            out,
            SeriesValue::BigInt(start),
            i128::from(start),
            i128::from(stop),
            step,
        )?;
    }
);

generator!(
    IntegerStep,
    (BigInt, (BigInt, BigInt)),
    |(Some(start), (Some(stop), Some(step))), _, out| {
        linear(
            out,
            SeriesValue::BigInt(start),
            i128::from(start),
            i128::from(stop),
            i128::from(step),
        )?;
    }
);

generator!(Dates, (Date, Date), |(Some(start), Some(stop)), _, out| {
    let step = if start <= stop { 1 } else { -1 };
    linear(
        out,
        SeriesValue::Date(start),
        i128::from(start),
        i128::from(stop),
        step,
    )?;
});

generator!(
    DayStep,
    (Date, (Date, Temporal)),
    |(Some(start), (Some(stop), Some(TemporalValue::IntervalDayTime(step)))), _, out| {
        let (picos, day) = (step.as_picos(), i128::from(PICOS_PER_DAY));
        if picos % day != 0 {
            return Err(invalid(
                "sequence step must be a day interval if start and end values are dates",
            ));
        }
        linear(
            out,
            SeriesValue::Date(start),
            i128::from(start),
            i128::from(stop),
            picos / day,
        )?;
    }
);

generator!(
    TimeStep,
    (Temporal, (Temporal, Temporal)),
    |(
        Some(TemporalValue::Timestamp(start)),
        (Some(TemporalValue::Timestamp(stop)), Some(TemporalValue::IntervalDayTime(step))),
    ),
     _,
     out| {
        linear(
            out,
            SeriesValue::Temporal(TemporalValue::Timestamp(start)),
            start.as_picos(),
            stop.as_picos(),
            step.as_picos(),
        )?;
    }
);

generator!(
    DateMonthStep,
    (Date, (Date, Temporal)),
    |(Some(start), (Some(stop), Some(TemporalValue::IntervalYearMonth(step)))), ty, out| {
        check_step(start, stop, i128::from(step))?;
        months(out, SeriesValue::Date(start), Value::Date(stop), step, ty)?;
    }
);

generator!(
    TimestampMonthStep,
    (Temporal, (Temporal, Temporal)),
    |(
        Some(TemporalValue::Timestamp(start)),
        (Some(TemporalValue::Timestamp(stop)), Some(TemporalValue::IntervalYearMonth(step))),
    ),
     ty,
     out| {
        check_step(start, stop, i128::from(step))?;
        months(
            out,
            SeriesValue::Temporal(TemporalValue::Timestamp(start)),
            Value::Temporal(TemporalValue::Timestamp(stop)),
            step,
            ty,
        )?;
    }
);

fn check_step<T: Ord>(start: T, stop: T, step: i128) -> Result<(), RowFailure> {
    if step == 0 {
        return Err(invalid("step must not be zero"));
    }
    if (step > 0 && start > stop) || (step < 0 && start < stop) {
        return Err(invalid(
            "sequence stop value must follow the direction of step",
        ));
    }
    Ok(())
}

fn length(distance: i128, step: i128) -> Result<usize, RowFailure> {
    let count = distance / step + 1;
    if !(1..=MAX_SEQUENCE).contains(&count) {
        return Err(invalid(
            "result of sequence function must not have more than 10000 entries",
        ));
    }
    Ok(count as usize)
}

fn linear(
    out: &mut Output<'_, '_>,
    first: SeriesValue,
    start: i128,
    stop: i128,
    step: i128,
) -> Result<(), RowFailure> {
    check_step(start, stop, step)?;
    out.series(first, step, length(stop - start, step)?, linear_value)
}

fn linear_value(
    start: SeriesValue,
    step: i128,
    index: usize,
    _: Option<TemporalType>,
) -> Result<SeriesValue, KernelFailure> {
    let delta = index as i128 * step;
    let overflow = || internal("linear sequence exceeds its checked range");
    Ok(match start {
        SeriesValue::BigInt(n) => {
            SeriesValue::BigInt(i64::try_from(i128::from(n) + delta).map_err(|_| overflow())?)
        }
        SeriesValue::Date(day) => {
            SeriesValue::Date(i32::try_from(i128::from(day) + delta).map_err(|_| overflow())?)
        }
        SeriesValue::Temporal(TemporalValue::Timestamp(t)) => {
            SeriesValue::Temporal(TemporalValue::Timestamp(
                TemporalMicros::from_picos(t.as_picos() + delta).ok_or_else(overflow)?,
            ))
        }
        _ => return Err(internal("unexpected linear sequence value")),
    })
}

fn calendar_value(value: SeriesValue) -> Result<Value, KernelFailure> {
    match value {
        SeriesValue::Date(day) => Ok(Value::Date(day)),
        SeriesValue::Temporal(t @ TemporalValue::Timestamp(_)) => Ok(Value::Temporal(t)),
        _ => Err(internal("unexpected month sequence value")),
    }
}

fn months(
    out: &mut Output<'_, '_>,
    first: SeriesValue,
    stop: Value,
    step: i32,
    ty: Option<TemporalType>,
) -> Result<(), RowFailure> {
    let start = calendar_value(first)?;
    let distance = date_shift::difference(Unit::Month, start, stop).map_err(RowFailure::data)?;
    let count = length(i128::from(distance), i128::from(step))?;
    // Month arithmetic is monotone. Check the far endpoint while a calendar
    // error can still be reported at this row's selected ordinal.
    if count > 1 {
        date_shift::add(Unit::Month, (count as i64 - 1) * i64::from(step), ty, start)
            .map_err(RowFailure::data)?;
    }
    out.series(first, i128::from(step), count, month_value)
}

fn month_value(
    first: SeriesValue,
    step: i128,
    index: usize,
    ty: Option<TemporalType>,
) -> Result<SeriesValue, KernelFailure> {
    if index == 0 {
        return Ok(first);
    }
    // Always shift from the original anchor so February cannot shorten March.
    let amount = i64::try_from(index as i128 * step)
        .map_err(|_| internal("month sequence offset overflow"))?;
    match date_shift::add(Unit::Month, amount, ty, calendar_value(first)?)
        .map_err(|_| internal("month sequence exceeds its checked range"))?
    {
        Value::Date(day) => Ok(SeriesValue::Date(day)),
        Value::Temporal(t @ TemporalValue::Timestamp(_)) => Ok(SeriesValue::Temporal(t)),
        _ => Err(internal("month sequence produced a foreign value")),
    }
}

enum Expand {
    Combinations,
    Ngrams,
}

// Trino 484 limits the total number of output elements, not the number of lists.
const MAX_WIDTH: usize = 5;
const COMBINATION_ELEMENTS: usize = 100_000;
const NGRAM_ELEMENTS: usize = 1_000_000;

impl RowFunction for Expand {
    type Inputs = (Array<Nested>, Integer);
    type Output = Array<Array<Nested>>;
    type State = ();

    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        (array, n): <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        out: &mut NestedWriter<'row, 'control, Array<Array<Nested>>>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let (Some(array), Some(n)) = (array, n) else {
            return Ok(RowResult::Null);
        };
        let len = array.len();
        let reason = DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT);
        match self {
            Self::Ngrams => {
                if n <= 0 {
                    return Err(invalid("N must be positive"));
                }
                let width = len.min(n as usize);
                let count = len - width + 1;
                let total = (count as u128) * (width as u128);
                if total > NGRAM_ELEMENTS as u128 {
                    return Err(work.diagnostic(
                        reason,
                        format_args!(
                            "ngrams result would have {total} elements, which exceeds the maximum of {NGRAM_ELEMENTS}"
                        ),
                    ));
                }
                out.check_append(count)?;
                for start in 0..count {
                    out.element(|window| {
                        crate::structure::append_range(window, &array, start..start + width, work)
                    })?;
                }
            }
            Self::Combinations => {
                if n < 0 {
                    return Err(work.diagnostic(
                        reason,
                        format_args!("combination size must not be negative: {n}"),
                    ));
                }
                let width = n as usize;
                if width > MAX_WIDTH {
                    return Err(work.diagnostic(
                        reason,
                        format_args!("combination size must not exceed {MAX_WIDTH}: {n}"),
                    ));
                }
                if width > len {
                    return Ok(RowResult::Value(()));
                }
                let mut count = 1usize;
                for i in 1..=width {
                    count = count
                        .checked_mul(len - width + i)
                        .map(|product| product / i)
                        .filter(|count| *count <= COMBINATION_ELEMENTS / width)
                        .ok_or_else(|| invalid("combinations exceed max size"))?;
                }
                out.check_append(count)?;
                // Advance the lowest movable position first. Width zero emits one empty list.
                let mut indices: [usize; MAX_WIDTH + 1] = std::array::from_fn(|i| i);
                indices[width] = len;
                for _ in 0..count {
                    out.element(|group| {
                        for &index in &indices[..width] {
                            group.element(|slot| slot.copy_layout_from(array.get(index)?))?;
                        }
                        Ok(())
                    })?;
                    if let Some(i) = (0..width).find(|&i| indices[i] + 1 < indices[i + 1]) {
                        indices[i] += 1;
                        for (j, index) in indices[..i].iter_mut().enumerate() {
                            *index = j;
                        }
                    }
                }
            }
        }
        Ok(RowResult::Value(()))
    }
}
