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

//! Exact calendar cuts in the input declaration. Coordinate arithmetic stays
//! wide until clipping, including the period just outside a type's range.

use std::ops::Bound::{self, Excluded, Included, Unbounded};

use arrow_schema::DataType;
use novarocks_scalar_types::{PICOS_PER_DAY, TemporalType, ValueKind};

use super::{MILLIS_PER_DAY, PICOS_PER_MILLI, Unit, period_start_millis, truncate_millis};
use crate::FunctionBindingError;
use crate::datetime_value::date32_to_gregorian;
use crate::preimage::{
    Binding, BoundPreimage, Constant, Exactness, Projection, Range, Ranges, Scale, Value,
};
use crate::temporal_value::gregorian_epoch_day;

type BoundResult = Result<Option<BoundPreimage>, FunctionBindingError>;

#[derive(Clone, Copy)]
enum Mapping {
    Year { day: i128 },
    Truncate { unit: Unit, date: bool },
    ToDate,
    Midnight,
    Widen,
}

pub fn year(binding: Binding<'_>) -> BoundResult {
    let day = match binding.input.value_type().kind() {
        ValueKind::Scalar(DataType::Date32) => 1,
        ValueKind::Temporal(TemporalType::Timestamp(_)) => i128::from(PICOS_PER_DAY),
        _ => return Ok(None),
    };
    Mapping::Year { day }.bind(binding, true)
}

pub fn truncate(binding: Binding<'_>) -> BoundResult {
    let [Constant::Varchar(text)] = binding.constants else {
        return Ok(None);
    };
    let Some(unit) = Unit::parse(text) else {
        return Ok(None);
    };
    let date = match binding.input.value_type().kind() {
        ValueKind::Scalar(DataType::Date32) if unit.is_calendar() => true,
        ValueKind::Temporal(TemporalType::Timestamp(_))
            if unit.is_calendar() || unit == Unit::Hour =>
        {
            false
        }
        _ => return Ok(None),
    };
    if binding.argument != 1 {
        return Ok(None);
    }
    Mapping::Truncate { unit, date }.bind(binding, date && unit == Unit::Day)
}

/// Ordinary timestamp-to-date CAST and date(timestamp) use the same day cut.
pub fn date(binding: Binding<'_>) -> BoundResult {
    use TemporalType::Timestamp;
    use ValueKind::{Scalar, Temporal};
    match (
        binding.input.value_type().kind(),
        binding.result.value_type().kind(),
    ) {
        (Temporal(Timestamp(_)), Scalar(DataType::Date32)) => Mapping::ToDate.bind(binding, true),
        (Scalar(DataType::Date32), Temporal(Timestamp(_))) => {
            Mapping::Midnight.bind(binding, false)
        }
        _ => Ok(None),
    }
}

pub fn widen(binding: Binding<'_>) -> BoundResult {
    let (Some(source), Some(target)) = (
        binding.input.value_type().temporal(),
        binding.result.value_type().temporal(),
    ) else {
        return Ok(None);
    };
    if !source.is_lossless_widening_to(target) {
        return Ok(None);
    }
    Mapping::Widen.bind(binding, true)
}

impl Mapping {
    fn bind(self, binding: Binding<'_>, total: bool) -> BoundResult {
        let input = binding.input.clone();
        let source = Scale::new(&input)?;
        let result = Scale::new(binding.result)?;
        Ok(Some(binding.bind(total, move |ranges, work| {
            let mut projected = Vec::with_capacity(ranges.ranges().len());
            for range in ranges.ranges() {
                work.step()?;
                let Some(low) = self.cut(range.low, false, source, result)? else {
                    return Ok(None);
                };
                let Some(high) = self.cut(range.high, true, source, result)? else {
                    return Ok(None);
                };
                if low >= high || low > source.max() || high <= source.min() {
                    continue;
                }
                let low = if low < source.min() {
                    Unbounded
                } else {
                    Included(endpoint(source, low)?)
                };
                let high = if matches!(range.high, Included(_))
                    && matches!(self, Self::Midnight | Self::Widen)
                {
                    // Preserve the closed floor cut of a one-to-one conversion.
                    let floor = high - source.step();
                    if floor > source.max() {
                        Unbounded
                    } else {
                        Included(endpoint(source, floor)?)
                    }
                } else if high > source.max() {
                    Unbounded
                } else {
                    Excluded(endpoint(source, high)?)
                };
                projected.push(Range { low, high });
            }
            Ok(Some(Projection {
                ranges: Ranges::new(input.clone(), projected, work)?,
                exactness: Exactness::Exact,
            }))
        })))
    }

    // Work with [low, high) cuts. An exclusive low or inclusive high needs
    // the first input strictly after the result value.
    fn cut(
        self,
        bound: Bound<Value>,
        upper: bool,
        source: Scale,
        result: Scale,
    ) -> Result<Option<i128>, FunctionBindingError> {
        let (value, after) = match bound {
            Unbounded => {
                return Ok(Some(if upper {
                    source.max() + source.step()
                } else {
                    source.min() - source.step()
                }));
            }
            Included(value) => (value, upper),
            Excluded(value) => (value, !upper),
        };
        let x = result.coordinate(value)?;
        Ok(self.first_input(x, after, source))
    }

    fn first_input(self, x: i128, after: bool, source: Scale) -> Option<i128> {
        let picos = i128::from(PICOS_PER_DAY);
        match self {
            Self::Year { day } => {
                let year = i64::try_from(x).ok()?.checked_add(i64::from(after))?;
                // The Date32 calendar covers every timestamp. Years beyond
                // it have the same cut as the nearest out-of-domain year.
                let year = year.clamp(
                    i64::from(date32_to_gregorian(i32::MIN).0) - 1,
                    i64::from(date32_to_gregorian(i32::MAX).0) + 1,
                );
                Some(i128::from(gregorian_epoch_day(year, 1, 1).ok()?) * day)
            }
            Self::Truncate { unit, date } => {
                let millis = if date {
                    x * i128::from(MILLIS_PER_DAY)
                } else {
                    x.div_euclid(PICOS_PER_MILLI)
                };
                let millis = i64::try_from(millis).ok()?;
                let coordinate = |start: i64| {
                    if date {
                        i128::from(start.div_euclid(MILLIS_PER_DAY))
                    } else {
                        i128::from(start) * PICOS_PER_MILLI
                    }
                };
                if !after && coordinate(truncate_millis(millis, unit)?) == x {
                    return Some(x);
                }
                Some(coordinate(period_start_millis(millis, unit, true)?))
            }
            Self::ToDate => Some((x + i128::from(after)) * picos),
            Self::Midnight | Self::Widen => {
                let step = if matches!(self, Self::Midnight) {
                    picos
                } else {
                    source.step()
                };
                let tick = x.div_euclid(step) + i128::from(after || x.rem_euclid(step) != 0);
                Some(tick * source.step())
            }
        }
    }
}

fn endpoint(scale: Scale, coordinate: i128) -> Result<Value, FunctionBindingError> {
    scale.value(coordinate).ok_or_else(|| {
        FunctionBindingError::InvalidBinding(
            "calendar cut does not align with its input type".into(),
        )
    })
}
