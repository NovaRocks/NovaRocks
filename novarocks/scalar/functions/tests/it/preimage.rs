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

use std::ops::Bound::{Excluded, Included, Unbounded};

use arrow_schema::DataType;
use novarocks_functions::{
    FunctionBindingError, FunctionValueType,
    preimage::{
        Range, Ranges, Scale,
        Value::{BigInt, Date, Temporal},
    },
};
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, PICOS_PER_SECOND, PureCompileControl,
    TemporalPrecision, TemporalType, TemporalValue, ValueKind, ValueLayout, ValueTypeRef,
    ValueTypeStorageLifetime,
};

use super::scalar_rows::Control;

fn temporal(ty: TemporalType) -> FunctionValueType {
    let storage = ValueTypeStorageLifetime::pure();
    let value = ValueTypeRef::try_new(ValueKind::Temporal(ty), true, storage.clone()).unwrap();
    let layout = ValueLayout::try_new(&ty.carrier(), storage).unwrap();
    FunctionValueType::try_from_value(value, layout).unwrap()
}

#[test]
fn dates_are_sorted_and_merged_without_filling_excluded_points() {
    let mut work = CompileCheckpoints::try_new(&Control, CompilePhase::Validate).unwrap();
    let dates = FunctionValueType::new(DataType::Date32, true);
    let ranges = Ranges::new(
        dates.clone(),
        vec![
            Range {
                low: Excluded(Date(3)),
                high: Excluded(Date(5)),
            },
            Range {
                low: Included(Date(0)),
                high: Excluded(Date(3)),
            },
            Range::point(Date(-1)),
            Range {
                low: Included(Date(0)),
                high: Excluded(Date(1)),
            },
            Range {
                low: Excluded(Date(7)),
                high: Excluded(Date(8)),
            },
            Range {
                low: Excluded(Date(i32::MAX)),
                high: Unbounded,
            },
        ],
        &mut work,
    )
    .unwrap();
    assert_eq!(ranges.value_type(), &dates);
    assert_eq!(
        ranges.ranges(),
        &[
            Range {
                low: Included(Date(-1)),
                high: Excluded(Date(3))
            },
            Range::point(Date(4)),
        ]
    );
    assert_eq!(ranges.ranges()[1].single_value(), Some(Date(4)));
    work.finish().unwrap();
}

#[test]
fn zoned_time_uses_sql_order_and_respects_the_declared_step() {
    let mut work = CompileCheckpoints::try_new(&Control, CompilePhase::Validate).unwrap();
    let ty = temporal(TemporalType::TimeWithTimeZone(
        TemporalPrecision::WHOLE_SECONDS,
    ));
    let clock = |seconds, offset_minutes| {
        Temporal(TemporalValue::TimeWithTimeZone {
            picos: seconds * PICOS_PER_SECOND,
            offset_minutes,
        })
    };
    let ranges = Ranges::new(
        ty.clone(),
        vec![
            Range::point(clock(0, -60)),
            Range::point(clock(3600, 60)),
            Range::point(clock(3600, 0)),
        ],
        &mut work,
    )
    .unwrap();
    assert_eq!(
        ranges.ranges(),
        &[Range::point(clock(0, 0)), Range::point(clock(3600, 0))]
    );
    let scale = Scale::new(&ty).unwrap();
    assert_eq!(scale.value(scale.max()), Some(clock(86399, 0)));
    assert_eq!(scale.value(scale.max() + scale.step()), None);
    assert_eq!(scale.value(1), None);
    work.finish().unwrap();
}

#[test]
fn mismatched_carriers_and_unaligned_endpoints_fail_instead_of_producing_empty_ranges() {
    let mut work = CompileCheckpoints::try_new(&Control, CompilePhase::Validate).unwrap();
    let ty = temporal(TemporalType::Time(TemporalPrecision::WHOLE_SECONDS));
    for value in [BigInt(0), Temporal(TemporalValue::Time(1))] {
        assert!(matches!(
            Ranges::new(ty.clone(), vec![Range::point(value)], &mut work),
            Err(FunctionBindingError::InvalidBinding(_))
        ));
    }
    work.finish().unwrap();
}

#[test]
fn range_normalization_preserves_compile_cancellation() {
    struct Cancel;
    impl PureCompileControl for Cancel {
        fn checkpoint(&self, _: CompilePhase, units: u32) -> Result<(), CompileControlError> {
            if units > 0 {
                return Err(CompileControlError::Cancelled);
            }
            Ok(())
        }
    }
    let mut work = CompileCheckpoints::try_new(&Cancel, CompilePhase::Validate).unwrap();
    let ty = FunctionValueType::new(DataType::Int64, false);
    let points = (0..1024).map(|n| Range::point(BigInt(n))).collect();
    assert!(matches!(
        Ranges::new(ty, points, &mut work),
        Err(FunctionBindingError::Control(
            CompileControlError::Cancelled
        ))
    ));
}
