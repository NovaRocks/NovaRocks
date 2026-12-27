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

//! Planning-only inverse images of non-NULL ordered values. The selected
//! overload owns the inverse and the SQL consumer owns three-valued logic.

use std::collections::BTreeMap;
use std::ops::Bound::{self, Excluded, Included, Unbounded};

use arrow_schema::DataType;
use novarocks_scalar_types::{
    CharacterKind, CompileCheckpoints, MAX_ZONED_TIMESTAMP_MILLIS, MIN_ZONED_TIMESTAMP_MILLIS,
    PICOS_PER_DAY, PICOS_PER_MICROSECOND, TemporalMicros, TemporalType, TemporalValue, TimeZoneKey,
    ValueKind,
};

use crate::{
    FunctionArgumentType, FunctionBindingError, FunctionBindingSelection, FunctionResultType,
    FunctionValueType,
};

fn invalid(message: &'static str) -> FunctionBindingError {
    FunctionBindingError::InvalidBinding(message.into())
}

/// Constants in signature order, omitting the argument being inverted.
#[derive(Clone, Copy, Debug)]
pub enum Constant<'a> {
    Varchar(&'a str),
}

/// One already selected scalar call. Binding must establish strict NULL
/// correspondence for this argument with these constants, even for IS NULL.
pub struct Binding<'a> {
    pub input: &'a FunctionValueType,
    pub result: &'a FunctionValueType,
    pub argument: usize,
    pub constants: &'a [Constant<'a>],
}

impl<'a> Binding<'a> {
    pub(crate) fn new(
        selected: &'a FunctionBindingSelection,
        argument: usize,
        constants: &'a [Constant<'a>],
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Self, FunctionBindingError> {
        let Some(FunctionArgumentType::Value(input)) = selected.argument_types.get(argument) else {
            return Err(invalid("preimage requires a selected value argument"));
        };
        let FunctionResultType::Scalar(result) = &selected.result_type else {
            return Err(invalid("preimage requires a scalar result"));
        };
        if constants.len() != selected.argument_types.len() - 1 {
            return Err(invalid("preimage constants differ from the selected arity"));
        }
        for (index, ty) in selected.argument_types.iter().enumerate() {
            work.step()?;
            if index == argument {
                continue;
            }
            let FunctionArgumentType::Value(ty) = ty else {
                return Err(invalid("preimage constant must have a value type"));
            };
            let constant = constants[index - usize::from(index > argument)];
            let matches = match (constant, ty.value_type().kind()) {
                (Constant::Varchar(_), ValueKind::String) => true,
                (Constant::Varchar(_), ValueKind::BoundedCharacter(character)) => {
                    character.kind() == CharacterKind::Varchar
                }
                _ => false,
            };
            if !matches {
                return Err(invalid("preimage constant differs from the selected type"));
            }
        }
        Ok(Self {
            input,
            result,
            argument,
            constants,
        })
    }

    /// Only prove totality if every legal input returns normally. A partial
    /// function can still have an exact preimage for every successful call.
    pub fn bind(
        self,
        total: bool,
        project: impl Fn(
            &Ranges,
            &mut CompileCheckpoints<'_>,
        ) -> Result<Option<Projection>, FunctionBindingError>
        + 'static,
    ) -> BoundPreimage {
        BoundPreimage {
            input: self.input.clone(),
            result: self.result.clone(),
            total,
            project: Box::new(project),
        }
    }
}

/// None declines the optimization. Binding and compile failures propagate.
pub type PreimageHook = fn(Binding<'_>) -> Result<Option<BoundPreimage>, FunctionBindingError>;

type Project = dyn Fn(
    &Ranges,
    &mut CompileCheckpoints<'_>,
) -> Result<Option<Projection>, FunctionBindingError>;

pub struct BoundPreimage {
    input: FunctionValueType,
    result: FunctionValueType,
    total: bool,
    project: Box<Project>,
}

impl BoundPreimage {
    pub fn total(&self) -> bool {
        self.total
    }

    pub fn project(
        &self,
        result: &Ranges,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Option<Projection>, FunctionBindingError> {
        work.step()?;
        if result.value_type() != &self.result {
            return Err(invalid("preimage range differs from the selected result"));
        }
        let projection = (self.project)(result, work)?;
        if let Some(projected) = &projection
            && projected.ranges.value_type() != &self.input
        {
            return Err(invalid("preimage range differs from the selected argument"));
        }
        Ok(projection)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Exactness {
    Exact,
    Conservative,
}

#[derive(Debug)]
pub struct Projection {
    pub ranges: Ranges,
    pub exactness: Exactness,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Value {
    BigInt(i64),
    Date(i32),
    Temporal(TemporalValue),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Range {
    pub low: Bound<Value>,
    pub high: Bound<Value>,
}

impl Range {
    pub fn point(value: Value) -> Self {
        Self {
            low: Included(value),
            high: Included(value),
        }
    }

    /// Normalization represents a discrete singleton as one closed point.
    pub fn single_value(&self) -> Option<Value> {
        match (self.low, self.high) {
            (Included(a), Included(b)) if a == b => Some(a),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Ranges {
    value_type: FunctionValueType,
    ranges: Vec<Range>,
}

impl Ranges {
    /// Normalize in SQL order. Closed coordinates identify empty intervals
    /// and adjacency at the declared precision; retain the original cuts for
    /// rendering non-singletons and for projection through another layer.
    pub fn new(
        value_type: FunctionValueType,
        ranges: Vec<Range>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Self, FunctionBindingError> {
        let scale = Scale::new(&value_type)?;
        let mut sorted = BTreeMap::new();
        for range in ranges {
            work.step()?;
            let start = match range.low {
                Unbounded => scale.min(),
                Included(value) => scale.coordinate(value)?,
                Excluded(value) => scale.coordinate(value)? + scale.step(),
            };
            let end = match range.high {
                Unbounded => scale.max(),
                Included(value) => scale.coordinate(value)?,
                Excluded(value) => scale.coordinate(value)? - scale.step(),
            };
            if start <= end {
                sorted.insert((start, end), range);
            }
        }
        let mut normalized: Vec<Range> = Vec::with_capacity(sorted.len());
        let mut previous_end = None;
        for ((start, end), range) in sorted {
            work.step()?;
            if let (Some(previous), Some(last)) = (previous_end, normalized.last_mut())
                && start <= previous + scale.step()
            {
                if end > previous {
                    last.high = range.high;
                    previous_end = Some(end);
                }
                continue;
            }
            normalized.push(if start == end {
                Range::point(
                    scale
                        .value(start)
                        .ok_or_else(|| invalid("invalid preimage point"))?,
                )
            } else {
                range
            });
            previous_end = Some(end);
        }
        Ok(Self {
            value_type,
            ranges: normalized,
        })
    }

    pub fn value_type(&self) -> &FunctionValueType {
        &self.value_type
    }

    pub fn ranges(&self) -> &[Range] {
        &self.ranges
    }

    pub fn is_empty(&self) -> bool {
        self.ranges.is_empty()
    }
}

#[derive(Clone, Copy, Debug)]
enum Kind {
    BigInt,
    Date,
    Temporal(TemporalType),
}

/// SQL order in integers, epoch days or picoseconds. The wider arithmetic
/// accommodates the entire timestamp range and its neighboring cuts.
#[derive(Clone, Copy, Debug)]
pub struct Scale {
    kind: Kind,
    min: i128,
    max: i128,
    step: i128,
}

impl Scale {
    pub fn new(ty: &FunctionValueType) -> Result<Self, FunctionBindingError> {
        let (kind, min, max, step) = match ty.value_type().kind() {
            ValueKind::Scalar(DataType::Int64) => {
                (Kind::BigInt, i128::from(i64::MIN), i128::from(i64::MAX), 1)
            }
            ValueKind::Scalar(DataType::Date32) => {
                (Kind::Date, i128::from(i32::MIN), i128::from(i32::MAX), 1)
            }
            ValueKind::Temporal(ty) => {
                let step = i128::from(ty.precision().picosecond_step());
                let (first, past) = match ty {
                    TemporalType::Time(_) | TemporalType::TimeWithTimeZone(_) => {
                        (0, i128::from(PICOS_PER_DAY))
                    }
                    TemporalType::Timestamp(_) => {
                        let micro = i128::from(PICOS_PER_MICROSECOND);
                        (
                            i128::from(i64::MIN) * micro,
                            (i128::from(i64::MAX) + 1) * micro,
                        )
                    }
                    TemporalType::TimestampWithTimeZone(_) => {
                        let milli = 1_000 * i128::from(PICOS_PER_MICROSECOND);
                        (
                            i128::from(MIN_ZONED_TIMESTAMP_MILLIS) * milli,
                            (i128::from(MAX_ZONED_TIMESTAMP_MILLIS) + 1) * milli,
                        )
                    }
                    TemporalType::Interval(_) => {
                        return Err(invalid("unsupported preimage interval type"));
                    }
                };
                (
                    Kind::Temporal(*ty),
                    -(-first).div_euclid(step) * step,
                    (past - 1).div_euclid(step) * step,
                    step,
                )
            }
            _ => return Err(invalid("unsupported preimage range type")),
        };
        Ok(Self {
            kind,
            min,
            max,
            step,
        })
    }

    pub fn min(self) -> i128 {
        self.min
    }
    pub fn max(self) -> i128 {
        self.max
    }
    pub fn step(self) -> i128 {
        self.step
    }

    pub fn coordinate(self, value: Value) -> Result<i128, FunctionBindingError> {
        match (self.kind, value) {
            (Kind::BigInt, Value::BigInt(value)) => Ok(i128::from(value)),
            (Kind::Date, Value::Date(value)) => Ok(i128::from(value)),
            (Kind::Temporal(ty), Value::Temporal(value)) => {
                value
                    .validate(ty)
                    .map_err(|_| invalid("invalid temporal preimage endpoint"))?;
                match value {
                    TemporalValue::Time(picos) => Ok(i128::from(picos)),
                    TemporalValue::TimeWithTimeZone {
                        picos,
                        offset_minutes,
                    } => Ok(i128::from(crate::trino_hash::normalized_time(
                        picos,
                        offset_minutes,
                    ))),
                    TemporalValue::Timestamp(time)
                    | TemporalValue::TimestampWithTimeZone { instant: time, .. } => {
                        Ok(time.as_picos())
                    }
                    _ => Err(invalid("invalid temporal preimage endpoint")),
                }
            }
            _ => Err(invalid(
                "preimage endpoint differs from the declared range type",
            )),
        }
    }

    /// Canonical UTC representatives are sufficient for comparison cuts.
    pub fn value(self, coordinate: i128) -> Option<Value> {
        if !(self.min..=self.max).contains(&coordinate) || coordinate % self.step != 0 {
            return None;
        }
        Some(match self.kind {
            Kind::BigInt => Value::BigInt(i64::try_from(coordinate).ok()?),
            Kind::Date => Value::Date(i32::try_from(coordinate).ok()?),
            Kind::Temporal(ty) => Value::Temporal(match ty {
                TemporalType::Time(_) => TemporalValue::Time(i64::try_from(coordinate).ok()?),
                TemporalType::TimeWithTimeZone(_) => TemporalValue::TimeWithTimeZone {
                    picos: i64::try_from(coordinate).ok()?,
                    offset_minutes: 0,
                },
                TemporalType::Timestamp(_) => {
                    TemporalValue::Timestamp(TemporalMicros::from_picos(coordinate)?)
                }
                TemporalType::TimestampWithTimeZone(_) => TemporalValue::TimestampWithTimeZone {
                    instant: TemporalMicros::from_picos(coordinate)?,
                    zone: TimeZoneKey::UTC,
                },
                TemporalType::Interval(_) => return None,
            }),
        })
    }
}
