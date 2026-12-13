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

//! Inspect the private grouping check independently of refresh and rewrite eligibility.

use super::*;
use novarocks_scalar_types::{TemporalPrecision, ValueField, ValueTypeStorageLifetime};

fn value(kind: ValueKind) -> ValueTypeRef {
    ValueTypeRef::try_new(kind, false, ValueTypeStorageLifetime::pure()).unwrap()
}

#[test]
fn grouping_may_hide_a_sign_or_time_zone() {
    let precision = TemporalPrecision::MICROSECONDS;
    for (kind, ambiguous) in [
        (ValueKind::Scalar(DataType::Int64), false),
        (ValueKind::Scalar(DataType::Float32), true),
        (ValueKind::Scalar(DataType::Float64), true),
        (ValueKind::Temporal(TemporalType::Time(precision)), false),
        (
            ValueKind::Temporal(TemporalType::Timestamp(precision)),
            false,
        ),
        (
            ValueKind::Temporal(TemporalType::TimeWithTimeZone(precision)),
            true,
        ),
        (
            ValueKind::Temporal(TemporalType::TimestampWithTimeZone(precision)),
            true,
        ),
    ] {
        let key = value(kind);
        assert_eq!(ambiguous_group_representative(&key), ambiguous, "{key:?}");
    }
}

#[test]
fn a_later_nested_field_can_change_the_group_representative() {
    let pure = ValueTypeStorageLifetime::pure;
    let integer = value(ValueKind::Scalar(DataType::Int64));
    for (item, ambiguous) in [
        (integer.clone(), false),
        (value(ValueKind::Scalar(DataType::Float64)), true),
        (
            value(ValueKind::Temporal(TemporalType::TimestampWithTimeZone(
                TemporalPrecision::PICOSECONDS,
            ))),
            true,
        ),
    ] {
        let key = value(ValueKind::Struct(Box::new([
            ValueField::new("id", integer.clone(), pure()),
            ValueField::new("items", value(ValueKind::List(item)), pure()),
        ])));
        assert_eq!(ambiguous_group_representative(&key), ambiguous, "{key:?}");
    }
}
