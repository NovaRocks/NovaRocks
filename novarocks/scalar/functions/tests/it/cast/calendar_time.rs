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

//! Calendar and time-of-day conversions for the full timestamp unit and zone matrix.

use crate::fixtures::{RecipeControl, time_modes, time_row};
use arrow_array::{
    Array, ArrayRef, Date32Array, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray,
};
use arrow_schema::{DataType, TimeUnit};
use novarocks_functions::{CastOperation, EvaluatedArgument, PreparedCastRecipe, Selection};
use novarocks_scalar_types::FunctionValueType;
use std::sync::Arc;

fn corpus(dtype: &DataType) -> ArrayRef {
    if dtype == &DataType::Date32 {
        return Arc::new(Date32Array::from(vec![
            Some(i32::MIN),
            Some(i32::MAX),
            Some(-1),
            Some(0),
            Some(1),
            Some(7),
            Some(-7),
            None,
        ]));
    }
    let DataType::Timestamp(unit, zone) = dtype else {
        panic!("exact calendar profile")
    };
    let multiplier = match unit {
        TimeUnit::Second => 1,
        TimeUnit::Millisecond => 1000,
        TimeUnit::Microsecond => 1000000,
        TimeUnit::Nanosecond => 1000000000,
    };
    let v = vec![
        Some(i64::MIN),
        Some(i64::MAX),
        Some(-1),
        Some(0),
        Some(1),
        Some(86401 * multiplier),
        Some(-86401 * multiplier),
        None,
    ];
    match unit {
        TimeUnit::Second => Arc::new(TimestampSecondArray::from(v).with_timezone_opt(zone.clone())),
        TimeUnit::Millisecond => {
            Arc::new(TimestampMillisecondArray::from(v).with_timezone_opt(zone.clone()))
        }
        TimeUnit::Microsecond => {
            Arc::new(TimestampMicrosecondArray::from(v).with_timezone_opt(zone.clone()))
        }
        TimeUnit::Nanosecond => {
            Arc::new(TimestampNanosecondArray::from(v).with_timezone_opt(zone.clone()))
        }
    }
}

fn expected(dtype: &DataType) -> Vec<Option<i64>> {
    match dtype {
        DataType::Date32 => vec![
            Some(0),
            Some(0),
            Some(0),
            Some(0),
            Some(0),
            Some(0),
            Some(0),
            None,
        ],
        DataType::Timestamp(TimeUnit::Second, _) => vec![
            None,
            None,
            Some(86399000000),
            Some(0),
            Some(1000000),
            Some(1000000),
            Some(86399000000),
            None,
        ],
        DataType::Timestamp(TimeUnit::Millisecond | TimeUnit::Microsecond, _) => vec![
            None,
            None,
            Some(86399000000),
            Some(0),
            Some(0),
            Some(1000000),
            Some(86399000000),
            None,
        ],
        DataType::Timestamp(TimeUnit::Nanosecond, _) => vec![
            Some(763000000),
            Some(85636000000),
            Some(0),
            Some(0),
            Some(0),
            Some(1000000),
            Some(86399000000),
            None,
        ],
        _ => unreachable!(),
    }
}

fn profiles(unit: TimeUnit) -> impl Iterator<Item = DataType> {
    [
        None,
        Some("UTC".into()),
        Some("Asia/Shanghai".into()),
        Some("+08:00".into()),
        Some("opaque-original-zone".into()),
    ]
    .into_iter()
    .map(move |z| DataType::Timestamp(unit, z))
}

fn differential(dtype: DataType) {
    for (allow, policy) in time_modes() {
        for nullable in [false, true] {
            for operation in [
                CastOperation::Carrier,
                CastOperation::Time,
                CastOperation::TimeFromDatetime,
            ] {
                let source = FunctionValueType::new(dtype.clone(), nullable);
                let target = FunctionValueType::new(DataType::Time64(TimeUnit::Microsecond), true);
                let recipe = PreparedCastRecipe::try_new(
                    operation,
                    &source,
                    &target,
                    policy,
                    allow,
                    None,
                    &RecipeControl,
                )
                .unwrap();
                let input = corpus(&dtype);
                let expected = expected(&dtype);
                for (array, values) in [
                    (input.clone(), expected.as_slice()),
                    (input.slice(1, 6), &expected[1..7]),
                    (input.slice(0, 0), &[][..]),
                ] {
                    let rows = (0..array.len())
                        .filter(|row| nullable || !array.is_null(*row))
                        .collect::<Vec<_>>();
                    let sparse = rows
                        .iter()
                        .copied()
                        .filter(|row| row % 3 == 0)
                        .collect::<Vec<_>>();
                    for (full, selected) in [(true, &rows), (false, &sparse)] {
                        let selection = Selection::try_sparse(array.len(), selected).unwrap();
                        let actual = selection
                            .iter()
                            .enumerate()
                            .map(|(ordinal, row)| {
                                let got = time_row(
                                    &recipe,
                                    EvaluatedArgument::Column(&array),
                                    ordinal,
                                    row,
                                );
                                assert_eq!(got, values[row]);
                                got
                            })
                            .collect::<Vec<_>>();
                        if nullable && full {
                            // Whole-vector equality also checks the number of rows for empty slices.
                            assert_eq!(actual, values);
                        }
                    }
                }
                assert_eq!(recipe.source_type(), &source);
                assert_eq!(recipe.result_type(), &target);
            }
        }
    }
}

#[test]
fn calendar_time_recipe_differential_date() {
    differential(DataType::Date32);
}

#[test]
fn calendar_time_recipe_differential_second() {
    for t in profiles(TimeUnit::Second) {
        differential(t);
    }
}

#[test]
fn calendar_time_recipe_differential_millisecond() {
    for t in profiles(TimeUnit::Millisecond) {
        differential(t);
    }
}

#[test]
fn calendar_time_recipe_differential_microsecond() {
    for t in profiles(TimeUnit::Microsecond) {
        differential(t);
    }
}

#[test]
fn calendar_time_recipe_differential_nanosecond() {
    for t in profiles(TimeUnit::Nanosecond) {
        differential(t);
    }
}
