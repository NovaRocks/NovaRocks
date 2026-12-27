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

use crate::fixtures::RecipeControl;
use arrow_array::{Array, ArrayRef, Decimal128Array, Decimal256Array};
use arrow_buffer::{NullBuffer, i256};
use arrow_schema::DataType;
use novarocks_functions::{
    CastOperation, CastRowResult, EvaluatedArgument, PreparedCastRecipe, SelectedValues, Selection,
};
use novarocks_scalar_types::{DecimalOverflowPolicy, FunctionValueType};
use std::sync::Arc;

pub(super) fn day(year: i32, month: u32, day: u32) -> i32 {
    use chrono::{Datelike, NaiveDate};
    NaiveDate::from_ymd_opt(year, month, day)
        .unwrap()
        .num_days_from_ce()
        - 719163
}

pub(super) fn decimal_input(wide: bool, p: u8, scale: i8, raw: Vec<Option<i128>>) -> ArrayRef {
    if wide {
        Arc::new(
            Decimal256Array::from(
                raw.into_iter()
                    .map(|value| value.map(i256::from_i128))
                    .collect::<Vec<_>>(),
            )
            .with_precision_and_scale(p, scale)
            .unwrap(),
        )
    } else {
        Arc::new(
            Decimal128Array::from(raw)
                .with_precision_and_scale(p, scale)
                .unwrap(),
        )
    }
}

pub(super) fn assert_conversion_bits(array: ArrayRef, expected: &[Option<u64>]) {
    assert_eq!(array.len(), expected.len());
    for allow in [false, true] {
        for policy in [
            DecimalOverflowPolicy::OutputNull,
            DecimalOverflowPolicy::ReportError,
        ] {
            let source = FunctionValueType::new(array.data_type().clone(), true);
            let target = FunctionValueType::new(DataType::Float64, true);
            let recipe = PreparedCastRecipe::try_new(
                CastOperation::Carrier,
                &source,
                &target,
                policy,
                allow,
                None,
                &RecipeControl,
            )
            .unwrap();
            for (row, expected) in expected.iter().copied().enumerate() {
                let actual = recipe
                    .evaluate_row(EvaluatedArgument::Column(&array), row, row, &RecipeControl)
                    .unwrap();
                if let Some(expected) = expected {
                    let CastRowResult::Float64(value) = actual else {
                        panic!("exact F64 result required: {actual:?}")
                    };
                    assert_eq!(
                        value.to_bits(),
                        expected,
                        "{:?} row {row}",
                        array.data_type()
                    );
                } else {
                    assert_eq!(actual, CastRowResult::Null);
                }
            }
        }
    }
}

/// Both float widths visit the same decimal inputs. Each supplies its own IEEE table.
pub(super) fn check_decimal_float(
    wide: bool,
    target: DataType,
    expected_row: fn(&ArrayRef, usize) -> CastRowResult,
) {
    let prepare = |a: &ArrayRef, nullable: bool, policy, allow| {
        let result_nullable = nullable
            || (target == DataType::Float32
                && matches!(a.data_type(), DataType::Decimal128(_, s) if *s < 0));
        PreparedCastRecipe::try_new(
            CastOperation::Carrier,
            &FunctionValueType::new(a.data_type().clone(), nullable),
            &FunctionValueType::new(target.clone(), result_nullable),
            policy,
            allow,
            None,
            &RecipeControl,
        )
        .unwrap()
    };
    let check = |recipe: &PreparedCastRecipe, array: &ArrayRef, ordinal, row| {
        let actual = recipe
            .evaluate_row(
                EvaluatedArgument::Column(array),
                ordinal,
                row,
                &RecipeControl,
            )
            .unwrap();
        match (actual, expected_row(array, row)) {
            (CastRowResult::Null, CastRowResult::Null) => {}
            (CastRowResult::Float32(got), CastRowResult::Float32(expected)) => {
                assert_eq!(got.to_bits(), expected.to_bits())
            }
            (CastRowResult::Float64(got), CastRowResult::Float64(expected)) => {
                assert_eq!(got.to_bits(), expected.to_bits())
            }
            (actual, expected) => {
                panic!("decimal cast row {row} returned {actual:?}, expected {expected:?}")
            }
        }
    };

    let max = if wide { 76 } else { 38 };
    // A nonnullable source and nullable result get a separate check below.
    for p in 1..=max {
        for scale in i8::MIN..=p as i8 {
            for nullable in [false, true] {
                let a = decimal_input(
                    wide,
                    p,
                    scale,
                    if nullable {
                        vec![Some(1), Some(-1), None, Some(i128::MIN), Some(i128::MAX)]
                    } else {
                        vec![Some(1), Some(-1), Some(0), Some(i128::MIN), Some(i128::MAX)]
                    },
                );
                for policy in [
                    DecimalOverflowPolicy::OutputNull,
                    DecimalOverflowPolicy::ReportError,
                ] {
                    for allow in [false, true] {
                        let recipe = prepare(&a, nullable, policy, allow);
                        for row in 0..a.len() {
                            check(&recipe, &a, row, row);
                        }
                    }
                }
            }
        }
    }
    for policy in [
        DecimalOverflowPolicy::OutputNull,
        DecimalOverflowPolicy::ReportError,
    ] {
        for allow in [false, true] {
            let a = decimal_input(wide, max, 2, vec![Some(0), Some(1), None, Some(-1)]).slice(1, 3);
            let recipe = prepare(&a, true, policy, allow);
            for (ordinal, row) in Selection::try_sparse(3, &[0, 2])
                .unwrap()
                .iter()
                .enumerate()
            {
                check(&recipe, &a, ordinal, row);
            }
            let compact = SelectedValues::try_new(
                Selection::try_sparse(3, &[0, 2]).unwrap(),
                a.data_type(),
                decimal_input(wide, max, 2, vec![Some(1), Some(-1)]),
                Box::default(),
            )
            .unwrap();
            for (ordinal, row) in [(0, 0), (1, 2)] {
                let expected = expected_row(&a, row);
                assert_eq!(
                    recipe
                        .evaluate_row(
                            EvaluatedArgument::SelectedColumn(&compact),
                            ordinal,
                            row,
                            &RecipeControl
                        )
                        .unwrap(),
                    expected
                );
            }
            let scalar = a.slice(2, 1);
            assert_eq!(
                recipe
                    .evaluate_row(EvaluatedArgument::Scalar(&scalar), 99, 500, &RecipeControl)
                    .unwrap(),
                expected_row(&a, 2)
            );
        }
    }
    let a = decimal_input(wide, max, 2, vec![Some(12345)]);
    for policy in [
        DecimalOverflowPolicy::OutputNull,
        DecimalOverflowPolicy::ReportError,
    ] {
        for allow in [false, true] {
            let recipe = PreparedCastRecipe::try_new(
                CastOperation::Carrier,
                &FunctionValueType::new(a.data_type().clone(), false),
                &FunctionValueType::new(target.clone(), true),
                policy,
                allow,
                None,
                &RecipeControl,
            )
            .unwrap();
            check(&recipe, &a, 0, 0);
        }
    }
    if wide {
        for p in [1, 76] {
            let a = decimal_input(true, p, i8::MIN, vec![Some(1)]);
            for policy in [
                DecimalOverflowPolicy::OutputNull,
                DecimalOverflowPolicy::ReportError,
            ] {
                for allow in [false, true] {
                    check(&prepare(&a, false, policy, allow), &a, 0, 0);
                }
            }
        }
        let a: ArrayRef = Arc::new(
            Decimal256Array::new(
                vec![i256::MIN, i256::MAX, i256::MIN].into(),
                Some(NullBuffer::from(vec![true, true, false])),
            )
            .with_precision_and_scale(76, 0)
            .unwrap(),
        );
        for row in 0..3 {
            check(
                &prepare(&a, true, DecimalOverflowPolicy::ReportError, true),
                &a,
                row,
                row,
            );
        }
    }
}
