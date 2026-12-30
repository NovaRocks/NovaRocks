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

//! Iceberg interpretations which cannot be inferred from Arrow carriers.
use std::sync::Arc;

use super::{corrupt, unsupported};
use crate::iceberg::spec::PrimitiveType;
use arrow::array::{
    Array, ArrayRef, BinaryArray, Decimal128Array, FixedSizeBinaryArray, Int64Array,
    Time64MicrosecondArray, TimestampMicrosecondArray, TimestampNanosecondArray,
};
use arrow::datatypes::{DataType, Field};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};

#[derive(Clone, Copy, Debug)]
pub(super) enum OrcScalar {
    Time,
    Micros,
    Nanos,
    Fixed(i32),
}

impl OrcScalar {
    pub(super) fn bind(
        source: &Field,
        target: &PrimitiveType,
    ) -> Result<Option<Self>, ConnectorError> {
        let attribute = |key: &str| source.metadata().get(key).map(String::as_str);
        let mismatch = || {
            corrupt(format!(
                "Iceberg ORC field {} conflicts with declared type {target}",
                source.name()
            ))
        };
        match source.data_type() {
            DataType::Int64 => match (attribute("iceberg.long-type"), target) {
                (Some("TIME"), PrimitiveType::Time) => Ok(Some(Self::Time)),
                (None | Some("LONG"), PrimitiveType::Long) => Ok(None),
                _ => Err(mismatch()),
            },
            DataType::Decimal128(38, 9) => {
                let unit = attribute("iceberg.timestamp-unit").unwrap_or("MICROS");
                match (attribute("orc.kind"), unit, target) {
                    (Some("9"), "MICROS", PrimitiveType::Timestamp)
                    | (Some("18"), "MICROS", PrimitiveType::Timestamptz) => Ok(Some(Self::Micros)),
                    (Some("9"), "NANOS", PrimitiveType::TimestampNs)
                    | (Some("18"), "NANOS", PrimitiveType::TimestamptzNs) => Ok(Some(Self::Nanos)),
                    (_, "MICROS" | "NANOS", _) => Err(mismatch()),
                    _ => Err(corrupt(format!(
                        "Iceberg ORC field {} has unknown timestamp unit {unit}",
                        source.name()
                    ))),
                }
            }
            DataType::Binary => {
                let length = attribute("iceberg.length");
                match (attribute("iceberg.binary-type"), target) {
                    (None | Some("BINARY"), PrimitiveType::Binary) if length.is_none() => Ok(None),
                    (Some("UUID"), PrimitiveType::Uuid) if length.is_none() => {
                        Ok(Some(Self::Fixed(16)))
                    }
                    (Some("FIXED"), PrimitiveType::Fixed(width))
                        if length.and_then(|n| n.parse::<u64>().ok()) == Some(*width) =>
                    {
                        Self::fixed(*width)
                    }
                    // Trino 484 writes both FIXED and BINARY without a marker.
                    (None, PrimitiveType::Fixed(width)) if length.is_none() => Self::fixed(*width),
                    _ => Err(mismatch()),
                }
            }
            _ => Ok(None),
        }
    }

    fn fixed(width: u64) -> Result<Option<Self>, ConnectorError> {
        let width = i32::try_from(width)
            .ok()
            .filter(|n| *n > 0)
            .ok_or_else(|| unsupported("Iceberg FIXED width is outside Arrow's range"))?;
        Ok(Some(Self::Fixed(width)))
    }

    pub(super) fn apply(
        self,
        values: &ArrayRef,
        name: &str,
        path: &str,
        reachable: Option<&arrow::buffer::NullBuffer>,
    ) -> Result<ArrayRef, ConnectorError> {
        let error = |reason: &str| corrupt(format!("Iceberg ORC field {name} in {path}: {reason}"));
        // The caller combined ancestor validity, active offsets and leaf nulls.
        let valid = |i| reachable.is_none_or(|mask| mask.is_valid(i));
        let nulls = reachable.or_else(|| values.nulls()).cloned();
        match self {
            Self::Fixed(width) => {
                let bytes = values
                    .as_any()
                    .downcast_ref::<BinaryArray>()
                    .ok_or_else(|| error("expected BINARY"))?;
                let fixed = FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                    bytes
                        .iter()
                        .enumerate()
                        .map(|(i, v)| v.filter(|_| valid(i))),
                    width,
                )
                .map_err(|cause| match cause {
                    arrow::error::ArrowError::MemoryError(message) => {
                        ConnectorError::new(ConnectorErrorKind::ResourceExhausted, message)
                    }
                    _ => error(&format!(
                        "expected exactly {width} bytes per value: {cause}"
                    )),
                })?;
                Ok(Arc::new(fixed))
            }
            Self::Time => {
                let times = values
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or_else(|| error("expected LONG"))?;
                if times
                    .iter()
                    .enumerate()
                    .filter_map(|(i, v)| v.filter(|_| valid(i)))
                    .any(|v| !(0..86_400_000_000).contains(&v))
                {
                    return Err(error("TIME is outside a day"));
                }
                Ok(Arc::new(Time64MicrosecondArray::new(
                    times.values().clone(),
                    nulls,
                )))
            }
            Self::Micros | Self::Nanos => {
                // FS has already applied the Trino 484 negative-second rule.
                // Narrow only after checking the unit of this individual leaf.
                let wide = values
                    .as_any()
                    .downcast_ref::<Decimal128Array>()
                    .ok_or_else(|| error("expected wide timestamp"))?;
                let divisor = if matches!(self, Self::Micros) {
                    1000
                } else {
                    1
                };
                let mut ticks = Vec::with_capacity(wide.len());
                for (i, ns) in wide.iter().enumerate() {
                    let Some(ns) = ns.filter(|_| valid(i)) else {
                        ticks.push(0);
                        continue;
                    };
                    if ns % divisor != 0 {
                        return Err(error("timestamp loses precision in MICROS"));
                    }
                    ticks.push(
                        i64::try_from(ns / divisor)
                            .map_err(|_| error("timestamp exceeds declared range"))?,
                    );
                }
                if matches!(self, Self::Micros) {
                    Ok(Arc::new(TimestampMicrosecondArray::new(
                        ticks.into(),
                        nulls,
                    )))
                } else {
                    Ok(Arc::new(TimestampNanosecondArray::new(ticks.into(), nulls)))
                }
            }
        }
    }
}
