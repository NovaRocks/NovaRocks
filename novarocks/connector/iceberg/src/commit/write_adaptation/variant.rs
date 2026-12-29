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

//! Split the bound execution envelope without converting any value through JSON.
use std::sync::Arc;

use super::WriteAdaptationError;
use arrow::array::{Array, ArrayRef, BinaryBuilder, LargeBinaryArray, StructArray};
use arrow::datatypes::{DataType, Field};
use novarocks_value_arrays::{reachability::SelectionSet, variant::VariantRef};

pub(super) fn expand(
    array: &ArrayRef,
    target: &Field,
    path: &str,
    reachable: Option<&SelectionSet>,
) -> Result<ArrayRef, WriteAdaptationError> {
    let input = array
        .as_any()
        .downcast_ref::<LargeBinaryArray>()
        .ok_or_else(|| format!("invalid Iceberg VARIANT carrier at {path}"))?;
    let DataType::Struct(fields) = target.data_type() else {
        return Err(format!("invalid Iceberg VARIANT target at {path}").into());
    };
    let mut metadata = BinaryBuilder::new();
    let mut values = BinaryBuilder::new();
    for row in 0..input.len() {
        if input.is_null(row) || reachable.is_some_and(|rows| !rows.contains(row)) {
            // The parent validity hides these child slots, including those
            // outside the range of a sliced list or map.
            metadata.append_value([]);
            values.append_null();
            continue;
        }
        let variant = VariantRef::from_serialized(input.value(row))
            .map_err(|e| format!("invalid Iceberg VARIANT at {path}, row {row}: {e}"))?;
        append(&mut metadata, variant.dictionary().bytes(), path)?;
        append(&mut values, variant.value().bytes(), path)?;
    }
    let nulls = if target.is_nullable() {
        input.nulls().cloned()
    } else {
        None
    };
    let array = StructArray::try_new(
        fields.clone(),
        vec![Arc::new(metadata.finish()), Arc::new(values.finish())],
        nulls,
    )
    .map_err(|e| format!("encode Iceberg VARIANT at {path}: {e}"))?;
    Ok(Arc::new(array))
}

fn append(
    builder: &mut BinaryBuilder,
    bytes: &[u8],
    path: &str,
) -> Result<(), WriteAdaptationError> {
    if builder.values_slice().len().saturating_add(bytes.len()) > i32::MAX as usize {
        return Err(WriteAdaptationError::ValueWidth {
            path: path.to_owned(),
            expected: i32::MAX as usize,
            actual: builder.values_slice().len().saturating_add(bytes.len()),
        });
    }
    builder.append_value(bytes);
    Ok(())
}
