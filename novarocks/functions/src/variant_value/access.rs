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

//! Exact selected SQL access to nominal Variant values.

use std::{fmt, sync::Arc};

use arrow_array::{
    Array, Int64Array, LargeBinaryArray, LargeStringArray, StringArray, StringViewArray,
    builder::BooleanBuilder,
};
use arrow_schema::DataType;
use novarocks_type_contract::OperatorFunction;
use novarocks_value_arrays::variant::{
    Primitive, ValueKind, VariantError, VariantRef, envelope_size,
};

use crate::{
    AggregateStateAllocator, EvaluatedArgument, KernelEvaluationControl, KernelFailure,
    ScalarCallInput, ScalarKernelInstance, SelectedValues,
    aggregate_host_allocator::HostAggregateAllocator,
    builtin::json_sql_selected::{self, RowFailure},
    json_value::JsonWork,
    kernel_control::{internal, invalid},
    kernel_input::EvaluationCheckpoints,
};

pub(crate) const IS_NULL: &str = "variant_is_null";
pub(crate) const SUBSCRIPT: &str = OperatorFunction::VariantSubscript.catalog_name();

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Operation {
    IsNull,
    Subscript,
}

impl Operation {
    pub(crate) fn result_carrier(self) -> DataType {
        match self {
            Self::IsNull => DataType::Boolean,
            Self::Subscript => DataType::LargeBinary,
        }
    }

    pub(crate) fn instance_retained_upper_bound(self) -> usize {
        match self {
            Self::IsNull => size_of::<IsNullInstance>(),
            Self::Subscript => {
                size_of::<SubscriptInstance>() + HostAggregateAllocator::metadata_allocation_bytes()
            }
        }
    }

    pub(crate) fn create_instance(
        self,
        host: Option<Arc<dyn AggregateStateAllocator>>,
    ) -> Result<Box<dyn ScalarKernelInstance>, KernelFailure> {
        match self {
            Self::IsNull => Ok(Box::new(IsNullInstance)),
            Self::Subscript => {
                let host = host
                    .filter(|host| host.opaque_allocation_host().is_some())
                    .ok_or_else(|| {
                        invalid("Variant subscript requires its scalar allocation host")
                    })?;
                let allocator = HostAggregateAllocator::try_new(Arc::clone(&host))?;
                Ok(Box::new(SubscriptInstance {
                    allocator,
                    host,
                    failed: false,
                }))
            }
        }
    }
}

struct IsNullInstance;

impl ScalarKernelInstance for IsNullInstance {
    fn evaluate<'a>(
        &mut self,
        input: ScalarCallInput<'_, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'a>, KernelFailure> {
        let [argument] = input.arguments() else {
            return Err(invalid(
                "variant_is_null requires one selected Variant argument",
            ));
        };
        let array = variant_argument(*argument)?;
        let selection = input.selection();
        let mut work = EvaluationCheckpoints::new(control);
        let result = (|| {
            work.flush()?;
            let mut values = BooleanBuilder::with_capacity(selection.len());
            for (ordinal, batch_row) in selection.iter().enumerate() {
                work.step()?;
                let row = argument.value_row(ordinal, batch_row);
                if array.is_null(row) {
                    values.append_null();
                } else {
                    let variant = VariantRef::from_serialized(array.value(row))
                        .map_err(KernelFailure::from_domain)?;
                    values.append_value(matches!(
                        variant.value().kind(),
                        ValueKind::Primitive(Primitive::Null)
                    ));
                }
            }
            SelectedValues::try_new_observed(
                selection,
                &DataType::Boolean,
                Arc::new(values.finish()),
                Box::new([]),
                || work.step(),
            )
        })();
        work.finish_result(result)
    }

    fn retained_bytes(&self) -> usize {
        size_of::<Self>()
    }
}

struct SubscriptInstance {
    allocator: HostAggregateAllocator,
    host: Arc<dyn AggregateStateAllocator>,
    failed: bool,
}

impl ScalarKernelInstance for SubscriptInstance {
    fn evaluate<'a>(
        &mut self,
        input: ScalarCallInput<'_, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'a>, KernelFailure> {
        if self.failed {
            return Err(KernelFailure::InstanceFailed);
        }
        let result = self.evaluate_selected(input, control);
        self.failed = result.is_err();
        result
    }

    fn retained_bytes(&self) -> usize {
        size_of::<Self>() + self.allocator.metadata_bytes()
    }
}

impl SubscriptInstance {
    fn evaluate_selected<'a>(
        &self,
        input: ScalarCallInput<'_, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'a>, KernelFailure> {
        let [argument, key] = input.arguments() else {
            return Err(invalid("Variant subscript requires two selected arguments"));
        };
        let array = variant_argument(*argument)?;
        let keys = KeyArray::bind(*key)?;
        let mut work = EvaluationCheckpoints::new(control);
        let result = json_sql_selected::assemble_bytes::<i64, _>(
            &DataType::LargeBinary,
            input.selection(),
            &[],
            false,
            &self.allocator,
            &self.host,
            &mut work,
            |ordinal, batch_row, work| {
                let row = argument.value_row(ordinal, batch_row);
                let key_row = key.value_row(ordinal, batch_row);
                if array.is_null(row) || key.array().is_null(key_row) {
                    return Ok(None);
                }
                let root = VariantRef::from_serialized(array.value(row))?;
                let child = subscript(root, keys.get(key_row), |bytes| {
                    for _ in 0..bytes.div_ceil(1024) {
                        work.step()?;
                    }
                    Ok(())
                })?;
                let Some(child) = child else { return Ok(None) };
                let envelope = child.envelope()?;
                let size = envelope_size(
                    child.dictionary().bytes().len(),
                    child.value().bytes().len(),
                )?;
                work.reserve_output(size)?;
                let mut result = Vec::new();
                result
                    .try_reserve_exact(size)
                    .map_err(|_| KernelFailure::ResourceExhausted)?;
                for bytes in envelope.segments() {
                    for chunk in bytes.chunks(1024) {
                        work.step()?;
                        result.extend_from_slice(chunk);
                    }
                }
                Ok(Some(result))
            },
        );
        work.finish_result(result)
    }
}

fn variant_argument<'a>(
    argument: EvaluatedArgument<'a>,
) -> Result<&'a LargeBinaryArray, KernelFailure> {
    argument
        .array()
        .as_any()
        .downcast_ref()
        .ok_or_else(|| internal("Variant argument does not use its checked LargeBinary carrier"))
}

enum KeyArray<'a> {
    Bigint(&'a Int64Array),
    Utf8(&'a StringArray),
    Utf8View(&'a StringViewArray),
    LargeUtf8(&'a LargeStringArray),
}

impl<'a> KeyArray<'a> {
    fn bind(key: EvaluatedArgument<'a>) -> Result<Self, KernelFailure> {
        let array = key.array().as_any();
        if let Some(array) = array.downcast_ref() {
            Ok(Self::Bigint(array))
        } else if let Some(array) = array.downcast_ref() {
            Ok(Self::Utf8(array))
        } else if let Some(array) = array.downcast_ref() {
            Ok(Self::Utf8View(array))
        } else if let Some(array) = array.downcast_ref() {
            Ok(Self::LargeUtf8(array))
        } else {
            Err(internal(
                "Variant subscript argument is outside its checked key carrier",
            ))
        }
    }

    fn get(&self, row: usize) -> Key<'a> {
        match self {
            Self::Bigint(array) => Key::Index(array.value(row)),
            Self::Utf8(array) => Key::Field(array.value(row)),
            Self::Utf8View(array) => Key::Field(array.value(row)),
            Self::LargeUtf8(array) => Key::Field(array.value(row)),
        }
    }
}

enum Key<'a> {
    Index(i64),
    Field(&'a str),
}

impl From<VariantError> for RowFailure {
    fn from(value: VariantError) -> Self {
        Self::Outer(KernelFailure::from_domain(value))
    }
}

fn subscript<'a>(
    root: VariantRef<'a>,
    key: Key<'_>,
    mut observe: impl FnMut(usize) -> Result<(), KernelFailure>,
) -> Result<Option<VariantRef<'a>>, RowFailure> {
    match key {
        Key::Index(index) => {
            let ValueKind::Array(array) = root.value().kind() else {
                return Err(RowFailure::VariantSubscript(SubscriptError::ExpectedArray(
                    value_name(root.value().kind()),
                )));
            };
            if index == 0 {
                return Err(RowFailure::VariantSubscript(SubscriptError::Zero));
            }
            if index < 0 {
                return Err(RowFailure::VariantSubscript(SubscriptError::Negative(
                    index,
                )));
            }
            if index as u64 > array.len() as u64 {
                return Err(RowFailure::VariantSubscript(SubscriptError::OutOfBounds {
                    index,
                    len: array.len(),
                }));
            }
            observe(1)?;
            root.element(index as usize - 1).map_err(Into::into)
        }
        Key::Field(key) => {
            if !matches!(root.value().kind(), ValueKind::Object(_)) {
                return Err(RowFailure::VariantSubscript(
                    SubscriptError::ExpectedObject(value_name(root.value().kind())),
                ));
            }
            root.field_observed(key, |bytes| observe(bytes).map_err(RowFailure::Outer))
        }
    }
}

#[derive(Debug)]
pub(crate) enum SubscriptError {
    ExpectedArray(&'static str),
    ExpectedObject(&'static str),
    Zero,
    Negative(i64),
    OutOfBounds { index: i64, len: usize },
}

impl fmt::Display for SubscriptError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ExpectedArray(actual) => write!(f, "VARIANT value is {actual}, not an array"),
            Self::ExpectedObject(actual) => write!(f, "VARIANT value is {actual}, not an object"),
            Self::Zero => f.write_str("VARIANT array indices start at 1"),
            Self::Negative(index) => write!(f, "VARIANT array subscript is negative: {index}"),
            Self::OutOfBounds { index, len } => {
                write!(
                    f,
                    "VARIANT array subscript must be less than or equal to array length: {index} > {len}"
                )
            }
        }
    }
}

fn value_name(value: ValueKind<'_>) -> &'static str {
    use Primitive::*;
    match value {
        ValueKind::Object(_) => "object",
        ValueKind::Array(_) => "array",
        ValueKind::Primitive(value) => match value {
            Null => "null",
            Boolean(true) => "boolean_true",
            Boolean(false) => "boolean_false",
            Int8(_) => "int8",
            Int16(_) => "int16",
            Int32(_) => "int32",
            Int64(_) => "int64",
            Double(_) => "double",
            Decimal4(..) => "decimal4",
            Decimal8(..) => "decimal8",
            Decimal16(..) => "decimal16",
            Date(_) => "date",
            TimestampUtcMicros(_) => "timestamp_utc_micros",
            TimestampLocalMicros(_) => "timestamp_ntz_micros",
            Float(_) => "float",
            Binary(_) => "binary",
            String(_) => "string",
            TimeMicros(_) => "time_ntz_micros",
            TimestampUtcNanos(_) => "timestamp_utc_nanos",
            TimestampLocalNanos(_) => "timestamp_ntz_nanos",
            Uuid(_) => "uuid",
        },
    }
}

#[cfg(test)]
mod tests;
