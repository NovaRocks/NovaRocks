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

//! Decode timestamps without first narrowing them to i64 nanoseconds.
//! Physical DECIMAL is rejected separately by the projection.

use std::sync::Arc;

use arrow::{
    array::{Array, ArrayData, ArrayRef, Date32Array, Decimal128Array, make_array},
    datatypes::{DataType, Decimal128Type, FieldRef, Schema},
};
use orc_rust::{proto::CalendarKind, schema::RootDataType};

use super::corrupt;
use crate::{FileError, FileErrorKind, FileResult};

const TIMESTAMP: DataType = DataType::Decimal128(38, 9);

pub(super) fn schema(roots: &RootDataType) -> Schema {
    let mut schema = roots.create_arrow_schema(&Default::default());
    schema.fields = schema.fields.iter().map(widen).collect();
    schema
}

fn widen(field: &FieldRef) -> FieldRef {
    let data_type = match field.data_type() {
        DataType::Timestamp(..) => TIMESTAMP,
        DataType::Struct(fields) => DataType::Struct(fields.iter().map(widen).collect()),
        DataType::List(element) => DataType::List(widen(element)),
        DataType::Map(entries, sorted) => DataType::Map(widen(entries), *sorted),
        _ => return Arc::clone(field),
    };
    Arc::new(field.as_ref().clone().with_data_type(data_type))
}

fn temporal(ty: &DataType) -> bool {
    match ty {
        DataType::Date32 | DataType::Decimal128(38, 9) => true,
        DataType::Struct(fields) => fields.iter().any(|f| temporal(f.data_type())),
        DataType::List(f) | DataType::Map(f, _) => temporal(f.data_type()),
        _ => false,
    }
}

pub(super) fn finish(values: ArrayRef, calendar: Option<i32>) -> FileResult<ArrayRef> {
    if !temporal(values.data_type()) {
        return Ok(values);
    }
    let calendar = calendar
        .map(CalendarKind::try_from)
        .transpose()
        .map_err(|_| FileError::unsupported(format!("unknown ORC calendar {calendar:?}")))?;
    normalize(
        values.to_data(),
        calendar == Some(CalendarKind::ProlepticGregorian),
    )
    .map(make_array)
}

// Julian/Gregorian and proleptic Gregorian agree from 1582-10-15 onward.
// The SDK exposes raw days and seconds without calendar conversion.
const CUTOVER_DAY: i32 = -141_427;
const SECOND: i128 = 1_000_000_000;

fn historical_date() -> FileError {
    FileError::unsupported("ORC values before 1582-10-15 require a proleptic Gregorian calendar")
}

fn normalize(data: ArrayData, proleptic: bool) -> FileResult<ArrayData> {
    match data.data_type() {
        DataType::Date32 => {
            if !proleptic
                && Date32Array::from(data.clone())
                    .iter()
                    .flatten()
                    .any(|day| day < CUTOVER_DAY)
            {
                return Err(historical_date());
            }
        }
        DataType::Decimal128(38, 9) => {
            let timestamps = Decimal128Array::from(data);
            let adjusted = timestamps.try_unary::<_, Decimal128Type, _>(|value| {
                // orc-rust 0.9.0 already subtracts one second for fractions
                // >= 1 ms. Trino 484 does this for any non-zero fraction.
                let ns = if value < 0 && (1..1_000_000).contains(&value.rem_euclid(SECOND)) {
                    value
                        .checked_sub(SECOND)
                        .ok_or_else(|| corrupt("ORC timestamp overflow"))?
                } else {
                    value
                };
                if !proleptic && ns < i128::from(CUTOVER_DAY) * 86_400 * SECOND {
                    return Err(historical_date());
                }
                Ok(ns)
            })?;
            return Ok(adjusted.with_data_type(TIMESTAMP).into_data());
        }
        _ if !data.child_data().is_empty() => {
            // The decoder already propagated parent NULLs through structs
            // and expanded lengths only for present lists and maps.
            let children = data
                .child_data()
                .iter()
                .map(|child| normalize(child.clone(), proleptic))
                .collect::<FileResult<_>>()?;
            return data
                .into_builder()
                .child_data(children)
                .build()
                .map_err(|e| {
                    FileError::with_source(
                        FileErrorKind::Corrupt,
                        "invalid nested ORC timestamp array",
                        e,
                    )
                });
        }
        _ => {}
    }
    Ok(data)
}
