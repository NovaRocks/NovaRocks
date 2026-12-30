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

//! Recognize a legal v3 DATE bound retained under a timestamp declaration.
//! iceberg-rust 0.11 expects eight bytes for every timestamp. A byte length
//! failure alone is ambiguous, so diagnose the first error in SDK order.
use std::array::TryFromSliceError;
use std::error::Error as _;

use crate::iceberg::{
    Error, ErrorKind, metadata_columns,
    spec::{Datum, FormatVersion, Manifest, PrimitiveType, Schema},
};
use apache_avro::{Reader, types::Value};

pub(super) fn parse(bytes: &[u8], version: FormatVersion) -> crate::iceberg::Result<Manifest> {
    crate::manifest::parse_manifest_checked(bytes).map_err(|error| {
        if version == FormatVersion::V3
            && error
                .source()
                .is_some_and(|source| source.is::<TryFromSliceError>())
            && first_invalid_bound_is_date(bytes) == Some(true)
        {
            Error::new(
                ErrorKind::FeatureUnsupported,
                "Iceberg v3 manifest retains a four-byte DATE bound for a timestamp field",
            )
            .with_source(error)
        } else {
            error
        }
    })
}

fn field<'a>(record: &'a Value, name: &str) -> Option<&'a Value> {
    let Value::Record(fields) = record else {
        return None;
    };
    let (_, value) = fields.iter().find(|(key, _)| key == name)?;
    Some(match value {
        Value::Union(_, inner) => inner,
        _ => value,
    })
}

// This inspects the existing bytes only on failure. Do not produce entries,
// repair statistics or infer a capability error if the layout is unclear.
fn first_invalid_bound_is_date(bytes: &[u8]) -> Option<bool> {
    let reader = Reader::new(bytes).ok()?;
    let schema: Schema = serde_json::from_slice(reader.user_metadata().get("schema")?).ok()?;
    for entry in reader {
        let entry = entry.ok()?;
        let data = field(&entry, "data_file")?;
        for name in ["lower_bounds", "upper_bounds"] {
            let bounds = match field(data, name)? {
                Value::Null => continue,
                Value::Array(bounds) => bounds,
                _ => return None,
            };
            for bound in bounds {
                let (Value::Int(id), Value::Bytes(bytes)) =
                    (field(bound, "key")?, field(bound, "value")?)
                else {
                    return None;
                };
                let Some(column) = schema
                    .field_by_id(*id)
                    .or_else(|| metadata_columns::get_metadata_field(*id).ok())
                else {
                    // Like the SDK, skip removed fields.
                    continue;
                };
                let ty = column.field_type.as_primitive_type()?;
                if Datum::try_from_bytes(bytes, ty.clone()).is_err() {
                    return Some(
                        bytes.len() == 4
                            && matches!(ty, PrimitiveType::Timestamp | PrimitiveType::TimestampNs),
                    );
                }
            }
        }
    }
    None
}

#[cfg(test)]
mod tests;
