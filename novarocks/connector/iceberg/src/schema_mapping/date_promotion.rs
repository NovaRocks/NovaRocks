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

//! The Iceberg v3 DATE promotion is directional. Midnight is defined on
//! the local timeline, never by attaching a session or writer time zone.
use crate::iceberg::spec::{FormatVersion, PrimitiveType};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum DatePromotion {
    Micros,
    Nanos,
}

impl DatePromotion {
    pub(crate) fn bind(
        version: FormatVersion,
        source: &PrimitiveType,
        target: &PrimitiveType,
    ) -> Option<Self> {
        match (version, source, target) {
            (FormatVersion::V3, PrimitiveType::Date, PrimitiveType::Timestamp) => {
                Some(Self::Micros)
            }
            (FormatVersion::V3, PrimitiveType::Date, PrimitiveType::TimestampNs) => {
                Some(Self::Nanos)
            }
            _ => None,
        }
    }

    pub(crate) fn midnight(self, days: i32) -> Option<i64> {
        let ticks_per_day = match self {
            Self::Micros => 86_400_000_000,
            Self::Nanos => 86_400_000_000_000,
        };
        i64::from(days).checked_mul(ticks_per_day)
    }
}
