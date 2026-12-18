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

use crate::aggregate_scalar::ScalarWork;
use crate::json_value::Node as JsonNode;
use crate::kernel_control::invalid;
use crate::trino_hash::{
    HashOperation, fold_ordered, hash_bytes, hash_long, json_hash, malformed_json, temporal_hash,
};
use crate::{FunctionValueType, KernelFailure};
use arrow_array::{
    Array, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Decimal128Array,
    FixedSizeBinaryArray, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array,
    Int64Array, LargeBinaryArray, LargeListArray, LargeStringArray, ListArray, MapArray,
    StringArray, StringViewArray, StructArray,
};
use arrow_schema::{DataType, Fields};
use novarocks_scalar_types::{
    CharacterKind, CompileCheckpoints, CompileControlError, TemporalType, ValueField, ValueKind,
    ValueLogicalType, ValueTypeRef,
};

use std::sync::Arc;
use xxhash_rust::xxh64::xxh64;

#[derive(Debug)]
struct HashRecipe {
    operation: HashOperation,
    kind: HashKind,
}

#[derive(Debug)]
enum HashKind {
    Null,
    Boolean,
    Int8,
    Int16,
    Int32,
    Int64,
    Real,
    Double,
    Date,
    Text {
        trim_padding: bool,
    },
    Binary,
    Decimal {
        short: bool,
    },
    Temporal(TemporalType),
    Uuid,
    Json,
    List(Box<HashRecipe>),
    Row(Box<[HashRecipe]>),
    Map {
        key: Box<HashRecipe>,
        value: Box<HashRecipe>,
    },
}

// The immutable recipe supplies both the actual operator and the exact recipe
// bytes written in a partial state. Full call provenance is checked separately
// against the exact aggregate signature.
#[derive(Debug)]
struct PreparedHash {
    recipe: HashRecipe,
    transport: Box<[u8]>,
}

#[derive(Clone, Debug)]
pub struct HashProfile(Arc<PreparedHash>);

impl PartialEq for HashProfile {
    fn eq(&self, other: &Self) -> bool {
        self.transport_profile() == other.transport_profile()
    }
}

impl Eq for HashProfile {}

impl HashProfile {
    pub(super) fn admits(
        value: &FunctionValueType,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<bool, CompileControlError> {
        map_hash_type_result(HashNode::new(value.value_type(), value.data_type()).admit(work))
            .map(|shape| shape.is_some())
    }

    pub(super) fn prepare_observed(
        value: &FunctionValueType,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Option<Self>, CompileControlError> {
        let mut transport = Vec::new();
        let recipe = map_hash_type_result(HashRecipe::prepare(
            HashNode::new(value.value_type(), value.data_type()),
            HashOperation::XxHash64,
            &mut transport,
            work,
        ))?;
        Ok(recipe.map(|recipe| {
            Self(Arc::new(PreparedHash {
                recipe,
                transport: transport.into_boxed_slice(),
            }))
        }))
    }

    #[cfg(test)]
    pub(super) fn prepare(value: &FunctionValueType) -> Option<Self> {
        let mut work = CompileCheckpoints::try_new(
            crate::binding_test_control(),
            novarocks_scalar_types::CompilePhase::FunctionSpecialization,
        )
        .unwrap();
        let prepared = Self::prepare_observed(value, &mut work).unwrap();
        work.finish().unwrap();
        prepared
    }

    pub(super) fn transport_profile(&self) -> &[u8] {
        &self.0.transport
    }

    pub(super) fn hash(
        &self,
        array: &dyn Array,
        row: usize,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<Option<u64>, KernelFailure> {
        self.0.recipe.hash(array, row, work)
    }
}

#[derive(Clone, Copy)]
struct HashNode<'a> {
    value: &'a ValueTypeRef,
    layout: &'a DataType,
}

enum HashShape<'a> {
    Leaf(u8, HashKind),
    Temporal(TemporalType),
    List(HashNode<'a>),
    Row {
        fields: &'a [ValueField],
        layouts: &'a Fields,
        columns: u16,
    },
    Map(HashNode<'a>, HashNode<'a>),
}

enum HashTypeError {
    Unsupported,
    Control(CompileControlError),
}

impl From<CompileControlError> for HashTypeError {
    fn from(error: CompileControlError) -> Self {
        Self::Control(error)
    }
}

fn map_hash_type_result<T>(
    result: Result<T, HashTypeError>,
) -> Result<Option<T>, CompileControlError> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(HashTypeError::Unsupported) => Ok(None),
        Err(HashTypeError::Control(cause)) => Err(cause),
    }
}

fn row_nodes<'a>(
    fields: &'a [ValueField],
    layouts: &'a Fields,
) -> impl Iterator<Item = HashNode<'a>> {
    fields
        .iter()
        .zip(layouts.iter())
        .map(|(field, layout)| HashNode::new(field.value_type(), layout.data_type()))
}

impl<'a> HashNode<'a> {
    fn new(value: &'a ValueTypeRef, layout: &'a DataType) -> Self {
        Self { value, layout }
    }

    fn shape(self, work: &mut CompileCheckpoints<'_>) -> Result<HashShape<'a>, HashTypeError> {
        work.step()?;
        use HashKind as Kind;
        let node = match (self.value.kind(), self.layout) {
            (ValueKind::Scalar(ty), layout) if ty == layout => {
                let (tag, kind) = match ty {
                    DataType::Null => (0, Kind::Null),
                    DataType::Boolean => (1, Kind::Boolean),
                    DataType::Int8 => (2, Kind::Int8),
                    DataType::Int16 => (3, Kind::Int16),
                    DataType::Int32 => (4, Kind::Int32),
                    DataType::Int64 => (5, Kind::Int64),
                    DataType::Float32 => (6, Kind::Real),
                    DataType::Float64 => (7, Kind::Double),
                    DataType::Date32 => (8, Kind::Date),
                    DataType::Decimal128(precision, _) if *precision <= 18 => {
                        (9, Kind::Decimal { short: true })
                    }
                    DataType::Decimal128(..) => (10, Kind::Decimal { short: false }),
                    _ => return Err(HashTypeError::Unsupported),
                };
                HashShape::Leaf(tag, kind)
            }
            (
                ValueKind::String | ValueKind::BoundedCharacter(_),
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
            ) => {
                let trim_padding = matches!(
                    self.value.kind(),
                    ValueKind::BoundedCharacter(ty) if ty.kind() == CharacterKind::Char
                );
                HashShape::Leaf(
                    if trim_padding { 12 } else { 11 },
                    Kind::Text { trim_padding },
                )
            }
            (
                ValueKind::Binary,
                DataType::Binary | DataType::LargeBinary | DataType::BinaryView,
            ) => HashShape::Leaf(13, Kind::Binary),
            (ValueKind::Temporal(temporal), layout) if layout == &temporal.carrier() => {
                HashShape::Temporal(*temporal)
            }
            (ValueKind::Nominal(ValueLogicalType::Uuid), DataType::FixedSizeBinary(16)) => {
                HashShape::Leaf(15, Kind::Uuid)
            }
            (ValueKind::Nominal(ValueLogicalType::Json), DataType::LargeBinary) => {
                HashShape::Leaf(16, Kind::Json)
            }
            (ValueKind::List(item), DataType::List(field) | DataType::LargeList(field)) => {
                HashShape::List(Self::new(item, field.data_type()))
            }
            (ValueKind::Struct(fields), DataType::Struct(layouts))
                if fields.len() == layouts.len() =>
            {
                // The transport records ROW arity in two bytes.
                let columns =
                    u16::try_from(fields.len()).map_err(|_| HashTypeError::Unsupported)?;
                HashShape::Row {
                    fields,
                    layouts,
                    columns,
                }
            }
            (ValueKind::Map { key, value }, DataType::Map(layout_entries, _)) => {
                let DataType::Struct(fields) = layout_entries.data_type() else {
                    return Err(HashTypeError::Unsupported);
                };
                let [key_field, value_field] = &fields[..] else {
                    return Err(HashTypeError::Unsupported);
                };
                HashShape::Map(
                    Self::new(key, key_field.data_type()),
                    Self::new(value, value_field.data_type()),
                )
            }
            // VARIANT needs both its reference operator and a recipe over
            // admitted values before it can enter this hash domain.
            _ => return Err(HashTypeError::Unsupported),
        };
        Ok(node)
    }

    fn admit(self, work: &mut CompileCheckpoints<'_>) -> Result<(), HashTypeError> {
        // Each borrowed edge follows a child of the validated ValueTypeRef.
        // Recursion uses its existing MAX_VALUE_TYPE_DEPTH bound regardless
        // of the Arrow layout wrappers or the number of fields in a ROW.
        match self.shape(work)? {
            HashShape::Leaf(..) | HashShape::Temporal(_) => Ok(()),
            HashShape::List(item) => item.admit(work),
            HashShape::Row {
                fields, layouts, ..
            } => row_nodes(fields, layouts).try_for_each(|child| child.admit(work)),
            HashShape::Map(key, value) => {
                key.admit(work)?;
                value.admit(work)
            }
        }
    }
}

impl HashRecipe {
    fn prepare(
        node: HashNode<'_>,
        operation: HashOperation,
        transport: &mut Vec<u8>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Self, HashTypeError> {
        // Each record starts with its requested operator and domain. Containers
        // have fixed arity except for ROW, whose field count precedes its children.
        let shape = node.shape(work)?;
        transport.push(match operation {
            HashOperation::XxHash64 => 0,
            HashOperation::HashCode => 1,
        });
        let kind = match shape {
            HashShape::Leaf(tag, kind) => {
                transport.push(tag);
                kind
            }
            HashShape::Temporal(temporal) => {
                let precision = temporal.precision().digits();
                let domain = match temporal {
                    TemporalType::Time(_) => 0,
                    TemporalType::TimeWithTimeZone(_) => 1,
                    TemporalType::Timestamp(_) => 2,
                    TemporalType::TimestampWithTimeZone(_) => 3,
                    TemporalType::Interval(q) if q.is_year_month() => 4,
                    TemporalType::Interval(_) => 5,
                };
                transport.extend_from_slice(&[14, domain, precision]);
                HashKind::Temporal(temporal)
            }
            HashShape::List(item) => {
                transport.push(17);
                HashKind::List(Box::new(Self::prepare(item, operation, transport, work)?))
            }
            HashShape::Row {
                fields,
                layouts,
                columns,
            } => {
                transport.push(18);
                transport.extend_from_slice(&columns.to_le_bytes());
                let children = row_nodes(fields, layouts)
                    .map(|child| Self::prepare(child, HashOperation::HashCode, transport, work))
                    .collect::<Result<Box<[_]>, _>>()?;
                HashKind::Row(children)
            }
            HashShape::Map(key, value) => {
                transport.push(19);
                HashKind::Map {
                    key: Box::new(Self::prepare(key, operation, transport, work)?),
                    value: Box::new(Self::prepare(value, operation, transport, work)?),
                }
            }
        };
        Ok(Self { operation, kind })
    }

    fn hash(
        &self,
        array: &dyn Array,
        row: usize,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<Option<u64>, KernelFailure> {
        use HashKind as Kind;
        work.step()?;
        if row >= array.len() {
            return Err(invalid(
                "approx_distinct address exceeds its selected array",
            ));
        }
        // Arrow's NullArray has no validity bitmap even though every logical
        // cell is NULL.
        if matches!(self.kind, Kind::Null) && array.data_type() == &DataType::Null {
            return Ok(None);
        }
        if array.is_null(row) {
            return Ok(None);
        }
        macro_rules! value {
            ($carrier:ty) => {
                carrier::<$carrier>(array)?.value(row)
            };
        }
        let hash = match &self.kind {
            Kind::Null => return Err(invalid("approx_distinct encountered a non-NULL UNKNOWN")),
            Kind::Boolean => hash_long(i64::from(value!(BooleanArray))),
            Kind::Int8 => self.operation.long(i64::from(value!(Int8Array))),
            Kind::Int16 => self.operation.long(i64::from(value!(Int16Array))),
            Kind::Int32 => self.operation.long(i64::from(value!(Int32Array))),
            Kind::Int64 => self.operation.long(value!(Int64Array)),
            Kind::Date => self.operation.long(i64::from(value!(Date32Array))),
            Kind::Real => {
                let value = value!(Float32Array);
                let bits = if value == 0.0 {
                    0
                } else if value.is_nan() {
                    f32::NAN.to_bits()
                } else {
                    value.to_bits()
                };
                self.operation.long(i64::from(bits as i32))
            }
            Kind::Double => {
                let value = value!(Float64Array);
                let bits = if value == 0.0 {
                    0
                } else if value.is_nan() {
                    f64::NAN.to_bits()
                } else {
                    value.to_bits()
                };
                self.operation.long(bits as i64)
            }
            Kind::Text { trim_padding } => {
                let text = match array.data_type() {
                    DataType::Utf8 => value!(StringArray),
                    DataType::LargeUtf8 => value!(LargeStringArray),
                    DataType::Utf8View => value!(StringViewArray),
                    _ => return Err(wrong_carrier()),
                };
                let text = if *trim_padding {
                    text.trim_end_matches(' ')
                } else {
                    text
                };
                hash_bytes(text.as_bytes(), &mut |_| work.step())?
            }
            Kind::Binary => {
                let bytes = match array.data_type() {
                    DataType::Binary => value!(BinaryArray),
                    DataType::LargeBinary => value!(LargeBinaryArray),
                    DataType::BinaryView => value!(BinaryViewArray),
                    _ => return Err(wrong_carrier()),
                };
                hash_bytes(bytes, &mut |_| work.step())?
            }
            Kind::Decimal { short: true } => {
                let value = i64::try_from(value!(Decimal128Array)).map_err(|_| {
                    invalid("approx_distinct short decimal value exceeds its declared carrier")
                })?;
                self.operation.long(value)
            }
            Kind::Decimal { short: false } => {
                let value = value!(Decimal128Array);
                hash_long((value >> 64) as i64) ^ hash_long(value as i64)
            }
            Kind::Temporal(temporal) => temporal_hash(self.operation, *temporal, array, row)?,
            Kind::Uuid => {
                let bytes: &[u8; 16] = value!(FixedSizeBinaryArray)
                    .try_into()
                    .map_err(|_| wrong_carrier())?;
                let (first, last) = bytes.split_at(8);
                xxh64(first, 0) ^ xxh64(last, 0)
            }
            Kind::Json => {
                let node =
                    JsonNode::from_root(value!(LargeBinaryArray)).map_err(|_| malformed_json())?;
                json_hash(node, &mut |_| work.step())?
            }
            Kind::List(item) => match array.data_type() {
                DataType::List(_) => {
                    let list = carrier::<ListArray>(array)?;
                    let offsets = list.value_offsets();
                    item.list_hash(
                        list.values().as_ref(),
                        offsets[row] as usize..offsets[row + 1] as usize,
                        work,
                    )?
                }
                DataType::LargeList(_) => {
                    let list = carrier::<LargeListArray>(array)?;
                    let offsets = list.value_offsets();
                    item.list_hash(
                        list.values().as_ref(),
                        offsets[row] as usize..offsets[row + 1] as usize,
                        work,
                    )?
                }
                _ => return Err(wrong_carrier()),
            },
            Kind::Row(fields) => {
                let row_array = carrier::<StructArray>(array)?;
                if row_array.num_columns() != fields.len() {
                    return Err(wrong_carrier());
                }
                let mut hash = 1_u64;
                for (field, column) in fields.iter().zip(row_array.columns()) {
                    hash = fold_ordered(hash, field.hash(column.as_ref(), row, work)?.unwrap_or(0));
                }
                hash
            }
            Kind::Map { key, value } => {
                let map = carrier::<MapArray>(array)?;
                let offsets = map.value_offsets();
                let mut hash = 0_u64;
                for entry in offsets[row] as usize..offsets[row + 1] as usize {
                    let key_hash = key.hash(map.keys().as_ref(), entry, work)?.unwrap_or(0);
                    let value_hash = value.hash(map.values().as_ref(), entry, work)?.unwrap_or(0);
                    hash = hash.wrapping_add(key_hash ^ value_hash);
                }
                hash
            }
        };
        Ok(Some(hash))
    }

    fn list_hash(
        &self,
        values: &dyn Array,
        rows: std::ops::Range<usize>,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<u64, KernelFailure> {
        let mut hash = 0;
        for row in rows {
            hash = fold_ordered(hash, self.hash(values, row, work)?.unwrap_or(0));
        }
        Ok(hash)
    }
}

fn carrier<T: Array + 'static>(array: &dyn Array) -> Result<&T, KernelFailure> {
    array.as_any().downcast_ref::<T>().ok_or_else(wrong_carrier)
}

fn wrong_carrier() -> KernelFailure {
    invalid("approx_distinct value differs from its prepared hash carrier")
}

#[cfg(test)]
#[path = "approx_distinct_hash_tests.rs"]
mod tests;
