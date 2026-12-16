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

//! The family validates each progression and owns element arithmetic.
//! This module stores only its checked shape and emits fixed-width values.

use super::super::super::{BigInt, Date, Temporal, runtime::temporal_type};
use super::{
    Array, Binding, Column, Context, DataType, EXHAUSTED, KernelFailure, Nested, NestedWriter,
    ResultSlot, child, invalid,
};
use novarocks_scalar_types::{TemporalType, TemporalValue};

#[derive(Clone, Copy)]
pub enum SeriesValue {
    BigInt(i64),
    Date(i32),
    Temporal(TemporalValue),
}

type Generate =
    fn(SeriesValue, i128, usize, Option<TemporalType>) -> Result<SeriesValue, KernelFailure>;

pub(super) struct Series {
    start: SeriesValue,
    step: i128,
    count: usize,
    generate: Generate,
}

impl NestedWriter<'_, '_, Array<Nested>> {
    /// Defer one already validated series. The generator receives the
    /// original start, step, zero-based index and exact temporal declaration.
    pub fn series(
        &mut self,
        start: SeriesValue,
        step: i128,
        count: usize,
        generate: Generate,
    ) -> ResultSlot {
        let target = child(self.binding, 0)?;
        let valid = match start {
            SeriesValue::BigInt(_) => {
                target.data_type() == &DataType::Int64 && temporal_type(target).is_none()
            }
            SeriesValue::Date(_) => target.data_type() == &DataType::Date32,
            SeriesValue::Temporal(_) => temporal_type(target).is_some(),
        };
        if !valid {
            return Err(invalid("series start differs from the selected item").into());
        }
        self.defer(count, |plan, ctx| {
            plan.generate(
                Series {
                    start,
                    step,
                    count,
                    generate,
                },
                ctx,
            )
        })
    }
}

pub(super) fn expand(
    series: &[Series],
    total: usize,
    column: &mut Column,
    binding: Binding<'_>,
    ctx: Context<'_, '_>,
) -> Result<(), KernelFailure> {
    let width = match binding.data_type() {
        DataType::FixedSizeBinary(width) => usize::try_from(*width).ok(),
        ty => ty.primitive_width(),
    }
    .ok_or_else(|| invalid("series requires a fixed-width item"))?;
    ctx.reserve(&mut column.data, total.checked_mul(width).ok_or(EXHAUSTED)?)?;
    let temporal = temporal_type(binding);
    for row in series {
        ctx.work.charge(1)?;
        for index in 0..row.count {
            let result = match (
                row.start,
                (row.generate)(row.start, row.step, index, temporal)?,
            ) {
                (SeriesValue::BigInt(_), SeriesValue::BigInt(value)) => {
                    NestedWriter::<BigInt>::new(column, binding, ctx).write(value)
                }
                (SeriesValue::Date(_), SeriesValue::Date(value)) => {
                    NestedWriter::<Date>::new(column, binding, ctx).write(value)
                }
                (SeriesValue::Temporal(_), SeriesValue::Temporal(value)) => {
                    NestedWriter::<Temporal>::new(column, binding, ctx).write(value)
                }
                _ => return Err(invalid("series generator changed item type")),
            };
            result.map_err(|error| match error {
                super::RowFailure::Call(cause) => cause,
                super::RowFailure::Data(_) => invalid("validated series failed during expansion"),
            })?;
        }
    }
    Ok(())
}
