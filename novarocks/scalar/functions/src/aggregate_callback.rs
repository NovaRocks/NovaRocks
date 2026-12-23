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

//! Native state carriers for the two reduction callbacks. Precision limits
//! are the short (long-backed) type boundaries in Trino 484.
use crate::FunctionValueType;
use arrow_schema::DataType;
use novarocks_scalar_types::{TemporalType, ValueKind};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReduceState {
    Primitive,
    Slice,
}

impl ReduceState {
    pub fn for_type(state: &FunctionValueType) -> Option<Self> {
        use TemporalType::*;
        match state.value_type().kind() {
            ValueKind::String | ValueKind::BoundedCharacter(_) | ValueKind::Binary => {
                Some(Self::Slice)
            }
            ValueKind::Scalar(
                DataType::Null
                | DataType::Boolean
                | DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::Float32
                | DataType::Float64
                | DataType::Date32
                | DataType::Decimal128(1..=18, _),
            ) => Some(Self::Primitive),
            ValueKind::Temporal(t)
                if match t {
                    Time(_) | Interval(_) => true,
                    TimeWithTimeZone(p) => p.digits() <= 9,
                    Timestamp(p) => p.fits_microseconds(),
                    TimestampWithTimeZone(p) => p.digits() <= 3,
                } =>
            {
                Some(Self::Primitive)
            }
            _ => None,
        }
    }
}
