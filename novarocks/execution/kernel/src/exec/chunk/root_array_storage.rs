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
use std::mem::{size_of, size_of_val};

use arrow::array::*;
use arrow::datatypes::{DataType, TimeUnit};
use novarocks_result_types::RootProfileV1;

/// No String allocation is needed on the inspection/failure path.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RootArrayStorageError {
    UnsupportedCarrier,
    UnsupportedSchemaType,
    CarrierDowncastMismatch,
    CarrierOuterOwnerMismatch,
    UnknownMetadataOwner,
    WorkExceeded,
}

impl std::fmt::Display for RootArrayStorageError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::UnsupportedCarrier => "root storage inspection has an unsupported carrier",
            Self::UnsupportedSchemaType => "root storage schema type is unsupported",
            Self::CarrierDowncastMismatch => {
                "root storage carrier downcast does not match its declared type"
            }
            Self::CarrierOuterOwnerMismatch => "root storage carrier has a different outer owner",
            Self::UnknownMetadataOwner => "root storage metadata has no exact owner proof",
            Self::WorkExceeded => "root storage inspection exceeds its structural work bound",
        })
    }
}
impl std::error::Error for RootArrayStorageError {}
impl novarocks_failure_types::FailureProjection for RootArrayStorageError {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use crate::runtime::task::ExecutionReason;
        use novarocks_failure_types::{FailureClass, FailureFact};
        let (class, reason) = match self {
            Self::UnsupportedCarrier => {
                (FailureClass::Invariant, ExecutionReason::RootStorageCarrier)
            }
            Self::UnknownMetadataOwner => {
                (FailureClass::Invariant, ExecutionReason::RootStorageOwner)
            }
            Self::UnsupportedSchemaType => (
                FailureClass::Invariant,
                ExecutionReason::RootStorageSchemaType,
            ),
            Self::CarrierDowncastMismatch => (
                FailureClass::Invariant,
                ExecutionReason::RootStorageDowncast,
            ),
            Self::CarrierOuterOwnerMismatch => (
                FailureClass::Invariant,
                ExecutionReason::RootStorageOuterOwner,
            ),
            Self::WorkExceeded => (
                FailureClass::Resource,
                ExecutionReason::RootStorageWorkBound,
            ),
        };
        FailureFact::new(class, reason.reason())
    }
}

/// Check standard Arrow representations without scanning rows or buffers.
pub(super) fn validate_carriers(
    client: bool,
    batch: &RecordBatch,
    inspect_type: &mut dyn FnMut(&DataType) -> Result<(), RootArrayStorageError>,
) -> Result<(), RootArrayStorageError> {
    if client && batch.num_columns() > RootProfileV1::MAX_COLUMNS {
        return Err(RootArrayStorageError::WorkExceeded);
    }
    let mut state = Inspection {
        nodes: 0,
        client,
        inspect_type,
    };
    for array in batch.columns() {
        state.array(array.as_ref(), 0)?;
    }
    Ok(())
}

struct Inspection<'a> {
    nodes: usize,
    client: bool,
    inspect_type: &'a mut dyn FnMut(&DataType) -> Result<(), RootArrayStorageError>,
}
impl Inspection<'_> {
    fn array(&mut self, array: &dyn Array, depth: usize) -> Result<(), RootArrayStorageError> {
        self.enter_node(depth)?;
        macro_rules! standard {
            ($ty:ty) => {{
                exact::<$ty>(array)?;
            }};
        }
        macro_rules! list {
            ($ty:ty) => {{
                self.array(exact::<$ty>(array)?.values().as_ref(), depth + 1)?;
            }};
        }
        match array.data_type() {
            DataType::Null => standard!(NullArray),
            DataType::Boolean => standard!(BooleanArray),
            DataType::Int8 => standard!(Int8Array),
            DataType::Int16 => standard!(Int16Array),
            DataType::Int32 => standard!(Int32Array),
            DataType::Int64 => standard!(Int64Array),
            DataType::UInt8 => standard!(UInt8Array),
            DataType::UInt16 => standard!(UInt16Array),
            DataType::UInt32 => standard!(UInt32Array),
            DataType::UInt64 => standard!(UInt64Array),
            DataType::Float32 => standard!(Float32Array),
            DataType::Float64 => standard!(Float64Array),
            DataType::Decimal128(_, _) => standard!(Decimal128Array),
            DataType::Decimal256(_, _) => standard!(Decimal256Array),
            DataType::Date32 => standard!(Date32Array),
            DataType::Date64 => standard!(Date64Array),
            DataType::Time32(TimeUnit::Second) => standard!(Time32SecondArray),
            DataType::Time32(TimeUnit::Millisecond) => standard!(Time32MillisecondArray),
            DataType::Time64(TimeUnit::Microsecond) => standard!(Time64MicrosecondArray),
            DataType::Time64(TimeUnit::Nanosecond) => standard!(Time64NanosecondArray),
            DataType::Timestamp(TimeUnit::Second, _) => standard!(TimestampSecondArray),
            DataType::Timestamp(TimeUnit::Millisecond, _) => standard!(TimestampMillisecondArray),
            DataType::Timestamp(TimeUnit::Microsecond, _) => standard!(TimestampMicrosecondArray),
            DataType::Timestamp(TimeUnit::Nanosecond, _) => standard!(TimestampNanosecondArray),
            DataType::Utf8 => standard!(StringArray),
            DataType::LargeUtf8 => standard!(LargeStringArray),
            DataType::Utf8View => standard!(StringViewArray),
            DataType::Binary => standard!(BinaryArray),
            DataType::LargeBinary => standard!(LargeBinaryArray),
            DataType::BinaryView => standard!(BinaryViewArray),
            DataType::FixedSizeBinary(_) => standard!(FixedSizeBinaryArray),
            DataType::List(_) => list!(ListArray),
            DataType::LargeList(_) => list!(LargeListArray),
            DataType::Struct(_) => self.structure(exact::<StructArray>(array)?, depth)?,
            DataType::Map(_, _) => {
                let a = exact::<MapArray>(array)?;
                // Map entries is an inline physical Struct, not an extra
                // semantic nesting level. Count its work but let key/value
                // children consume the one Map semantic level.
                self.enter_node(depth)?;
                self.structure(a.entries(), depth)?;
                (self.inspect_type)(a.entries().data_type())?;
            }
            DataType::Dictionary(key, value)
                if key.as_ref() == &DataType::Int32
                    && matches!(value.as_ref(), DataType::Utf8 | DataType::LargeUtf8) =>
            {
                let a = exact::<DictionaryArray<arrow::datatypes::Int32Type>>(array)?;
                self.array(a.keys(), depth)?;
                // All values retain their original backing, irrespective of
                // which keys the visible root rows happen to reference.
                self.array(a.values().as_ref(), depth)?;
            }
            _ => return Err(RootArrayStorageError::UnsupportedCarrier),
        }
        (self.inspect_type)(array.data_type())
    }

    fn enter_node(&mut self, depth: usize) -> Result<(), RootArrayStorageError> {
        self.nodes = self
            .nodes
            .checked_add(1)
            .filter(|nodes| !self.client || *nodes <= 2 * RootProfileV1::SCHEMA_TYPE_NODES)
            .ok_or(RootArrayStorageError::WorkExceeded)?;
        if depth > RootProfileV1::MAX_DEPTH {
            return Err(RootArrayStorageError::WorkExceeded);
        }
        Ok(())
    }

    fn structure(
        &mut self,
        array: &StructArray,
        depth: usize,
    ) -> Result<(), RootArrayStorageError> {
        for child in array.columns() {
            self.array(child.as_ref(), depth + 1)?;
        }
        Ok(())
    }
}

fn exact<T: Array + 'static>(array: &dyn Array) -> Result<&T, RootArrayStorageError> {
    let value = array
        .as_any()
        .downcast_ref::<T>()
        .ok_or(RootArrayStorageError::CarrierDowncastMismatch)?;
    // Do not accept a wrapper exposing a different embedded standard array
    // through as_any(): its outer owner would not be represented by this proof.
    if size_of_val(array) != size_of::<T>()
        || std::ptr::from_ref(array).cast::<()>() != std::ptr::from_ref(value).cast::<()>()
    {
        return Err(RootArrayStorageError::CarrierOuterOwnerMismatch);
    }
    Ok(value)
}

#[cfg(test)]
pub(crate) fn validate_array(array: &dyn Array) -> Result<(), RootArrayStorageError> {
    Inspection {
        nodes: 0,
        client: true,
        inspect_type: &mut |_| Ok(()),
    }
    .array(array, 0)
}
#[cfg(test)]
mod tests;
