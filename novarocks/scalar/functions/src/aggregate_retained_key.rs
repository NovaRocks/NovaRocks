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

use crate::aggregate_scalar::{ScalarStateAllocator, TrackedAggScalarValue};
use novarocks_scalar_types::KeyLeaf;
use novarocks_value_arrays::{
    ValueError, ValueViolation,
    hash_eq::{RetainedKeyChild, RetainedKeyContents, RetainedKeyValue},
};
impl<A: ScalarStateAllocator> RetainedKeyValue for TrackedAggScalarValue<A> {
    fn contents(&self, leaf: Option<KeyLeaf>) -> Result<RetainedKeyContents<'_>, ValueError> {
        use RetainedKeyContents as Value;
        Ok(match (self, leaf) {
            (
                Self::Binary(bytes),
                Some(KeyLeaf::Number | KeyLeaf::Json | KeyLeaf::Variant | KeyLeaf::FixedBytes),
            ) => Value::Bytes(bytes),
            (Self::Bool(value), Some(KeyLeaf::Boolean)) => Value::Boolean(*value),
            (Self::Int64(value) | Self::Timestamp(value), Some(KeyLeaf::Signed)) => {
                Value::Signed(*value)
            }
            (Self::Date32(value), Some(KeyLeaf::Signed)) => Value::Signed(i64::from(*value)),
            (Self::Float64(value), Some(KeyLeaf::Float32)) => Value::Float32(*value as f32),
            (Self::Float64(value), Some(KeyLeaf::Float64)) => Value::Float64(*value),
            (Self::Decimal128(value), Some(KeyLeaf::Decimal128)) => Value::Decimal128(*value),
            (Self::Decimal256(value), Some(KeyLeaf::Decimal256)) => {
                Value::Decimal256(value.to_le_bytes())
            }
            (
                Self::Utf8(bytes) | Self::Binary(bytes),
                Some(KeyLeaf::Bytes | KeyLeaf::Character(_)),
            ) => Value::Bytes(bytes),
            (Self::Decimal128(value), Some(KeyLeaf::FixedBytes)) => {
                Value::Fixed16(value.to_be_bytes())
            }
            (Self::Temporal(original, value), Some(KeyLeaf::Temporal(expected)))
                if original == &expected =>
            {
                Value::Temporal(*value)
            }
            (Self::List(items), None) => Value::List(items.len()),
            (Self::Struct(fields), None) => Value::Struct(fields.len()),
            (Self::Map(entries), None) => Value::Map(entries.len()),
            _ => return Err(ValueError::invariant(ValueViolation::Carrier)),
        })
    }

    fn child(&self, kind: RetainedKeyChild, index: usize) -> Option<&dyn RetainedKeyValue> {
        let child = match (self, kind) {
            (Self::List(items), RetainedKeyChild::Item) => items.get(index)?,
            (Self::Struct(fields), RetainedKeyChild::Field) => fields.get(index)?,
            (Self::Map(entries), RetainedKeyChild::MapKey) => &entries.get(index)?.0,
            (Self::Map(entries), RetainedKeyChild::MapValue) => &entries.get(index)?.1,
            _ => return None,
        };
        child.as_ref().map(|value| value as &dyn RetainedKeyValue)
    }
}
