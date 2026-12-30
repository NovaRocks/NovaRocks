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

//! Trino type operators shared by checksum and approximate distinct.
//! Only the sketch embeds the recipe in its transport. Checksum carries
//! the additive contribution and never needs to hash an intermediate.
use crate::aggregate_host_allocator::HostAggregateAllocator;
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
    Number,
    Variant,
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
        map_hash_type_result(
            HashNode::new(value.value_type(), value.data_type())
                .admit(HashDomain::ApproxDistinct, work),
        )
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
            &mut RecipeOutput::Sketch(&mut transport),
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
        self.0.recipe.hash(array, row, work, None)
    }
}

/// Prepared Trino XX_HASH_64 operator for a single checksum argument.
#[derive(Clone, Debug)]
pub struct ChecksumHash {
    recipe: Arc<HashRecipe>,
    requires_scratch: bool,
}

impl ChecksumHash {
    pub fn admits(
        value: &FunctionValueType,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<bool, CompileControlError> {
        let root = HashNode::new(value.value_type(), value.data_type());
        map_hash_type_result(root.admit(HashDomain::Checksum, work)).map(|shape| shape.is_some())
    }

    pub fn prepare_observed(
        value: &FunctionValueType,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Option<Self>, CompileControlError> {
        let mut requires_scratch = false;
        let recipe = map_hash_type_result(HashRecipe::prepare(
            HashNode::new(value.value_type(), value.data_type()),
            HashOperation::XxHash64,
            &mut RecipeOutput::Checksum(&mut requires_scratch),
            work,
        ))?;
        Ok(recipe.map(|recipe| Self {
            recipe: Arc::new(recipe),
            requires_scratch,
        }))
    }

    /// Only VARIANT leaves can need host-backed traversal frames.
    pub fn requires_scratch(&self) -> bool {
        self.requires_scratch
    }

    pub fn hash(
        &self,
        array: &dyn Array,
        row: usize,
        work: &mut ScalarWork<'_, '_>,
        allocator: Option<&HostAggregateAllocator>,
    ) -> Result<Option<u64>, KernelFailure> {
        self.recipe.hash(array, row, work, allocator)
    }
}

#[derive(Clone, Copy)]
enum HashDomain {
    ApproxDistinct,
    Checksum,
}

enum RecipeOutput<'a> {
    Sketch(&'a mut Vec<u8>),
    Checksum(&'a mut bool),
}

impl RecipeOutput<'_> {
    fn domain(&self) -> HashDomain {
        match self {
            Self::Sketch(_) => HashDomain::ApproxDistinct,
            Self::Checksum(_) => HashDomain::Checksum,
        }
    }
    fn record(&mut self, bytes: &[u8]) {
        if let Self::Sketch(transport) = self {
            transport.extend_from_slice(bytes);
        }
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
    Number,
    Variant,
    List(HashNode<'a>),
    Row {
        fields: &'a [ValueField],
        layouts: &'a Fields,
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

    fn shape(
        self,
        domain: HashDomain,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<HashShape<'a>, HashTypeError> {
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
            // Trino ColorType inherits AbstractIntType's signed hash. Keep the
            // sketch profile distinct from INTEGER even though the hash agrees.
            (ValueKind::Nominal(ValueLogicalType::Color), DataType::Int32) => {
                HashShape::Leaf(20, Kind::Int32)
            }
            (ValueKind::Nominal(ValueLogicalType::Uuid), DataType::FixedSizeBinary(16)) => {
                HashShape::Leaf(15, Kind::Uuid)
            }
            // Trino hashes the two halves of an address as it does for UUID.
            (ValueKind::Nominal(ValueLogicalType::IpAddress), DataType::FixedSizeBinary(16)) => {
                HashShape::Leaf(21, Kind::Uuid)
            }
            (ValueKind::Nominal(ValueLogicalType::Json), DataType::LargeBinary) => {
                HashShape::Leaf(16, Kind::Json)
            }
            (ValueKind::Nominal(ValueLogicalType::Number), DataType::LargeBinary)
                if matches!(domain, HashDomain::Checksum) =>
            {
                HashShape::Number
            }
            (ValueKind::Nominal(ValueLogicalType::Variant), DataType::LargeBinary)
                if matches!(domain, HashDomain::Checksum) =>
            {
                HashShape::Variant
            }
            (ValueKind::List(item), DataType::List(field) | DataType::LargeList(field)) => {
                HashShape::List(Self::new(item, field.data_type()))
            }
            (ValueKind::Struct(fields), DataType::Struct(layouts))
                if fields.len() == layouts.len() =>
            {
                // Only the sketch transport records ROW arity in two bytes.
                if matches!(domain, HashDomain::ApproxDistinct)
                    && u16::try_from(fields.len()).is_err()
                {
                    return Err(HashTypeError::Unsupported);
                }
                HashShape::Row { fields, layouts }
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
            _ => return Err(HashTypeError::Unsupported),
        };
        Ok(node)
    }

    fn admit(
        self,
        domain: HashDomain,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), HashTypeError> {
        // Each borrowed edge follows a child of the validated ValueTypeRef.
        // Recursion uses its existing MAX_VALUE_TYPE_DEPTH bound regardless
        // of the Arrow layout wrappers or the number of fields in a ROW.
        match self.shape(domain, work)? {
            HashShape::Leaf(..)
            | HashShape::Temporal(_)
            | HashShape::Number
            | HashShape::Variant => Ok(()),
            HashShape::List(item) => item.admit(domain, work),
            HashShape::Row { fields, layouts } => {
                row_nodes(fields, layouts).try_for_each(|child| child.admit(domain, work))
            }
            HashShape::Map(key, value) => {
                key.admit(domain, work)?;
                value.admit(domain, work)
            }
        }
    }
}

impl HashRecipe {
    fn prepare(
        node: HashNode<'_>,
        operation: HashOperation,
        output: &mut RecipeOutput<'_>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Self, HashTypeError> {
        // Each record starts with its requested operator and domain. Containers
        // have fixed arity except for ROW, whose field count precedes its children.
        let shape = node.shape(output.domain(), work)?;
        output.record(&[match operation {
            HashOperation::XxHash64 => 0,
            HashOperation::HashCode => 1,
        }]);
        let kind = match shape {
            HashShape::Leaf(tag, kind) => {
                output.record(&[tag]);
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
                output.record(&[14, domain, precision]);
                HashKind::Temporal(temporal)
            }
            HashShape::Number => HashKind::Number,
            HashShape::Variant => {
                if let RecipeOutput::Checksum(requires_scratch) = output {
                    **requires_scratch = true;
                }
                HashKind::Variant
            }
            HashShape::List(item) => {
                output.record(&[17]);
                HashKind::List(Box::new(Self::prepare(item, operation, output, work)?))
            }
            HashShape::Row { fields, layouts } => {
                if let RecipeOutput::Sketch(transport) = output {
                    transport.push(18);
                    let columns =
                        u16::try_from(fields.len()).map_err(|_| HashTypeError::Unsupported)?;
                    transport.extend_from_slice(&columns.to_le_bytes());
                }
                // RowType in Trino 484 always binds HASH_CODE for fields,
                // including when the row itself is asked for XX_HASH_64.
                let children = row_nodes(fields, layouts)
                    .map(|child| Self::prepare(child, HashOperation::HashCode, output, work))
                    .collect::<Result<Box<[_]>, _>>()?;
                HashKind::Row(children)
            }
            HashShape::Map(key, value) => {
                output.record(&[19]);
                HashKind::Map {
                    key: Box::new(Self::prepare(key, operation, output, work)?),
                    value: Box::new(Self::prepare(value, operation, output, work)?),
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
        allocator: Option<&HostAggregateAllocator>,
    ) -> Result<Option<u64>, KernelFailure> {
        use HashKind as Kind;
        work.step()?;
        if row >= array.len() {
            return Err(invalid("aggregate hash address exceeds its selected array"));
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
            Kind::Null => return Err(invalid("aggregate hash encountered a non-NULL UNKNOWN")),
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
                let mut bytes = text.as_bytes();
                if *trim_padding {
                    while bytes.last() == Some(&b' ') {
                        work.step()?;
                        bytes = &bytes[..bytes.len() - 1];
                    }
                }
                hash_bytes(bytes, &mut |_| work.step())?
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
                    invalid("aggregate hash short decimal value exceeds its declared carrier")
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
            Kind::Number => {
                let number = novarocks_scalar_types::NumberRef::decode(value!(LargeBinaryArray))
                    .map_err(|error| crate::kernel_control::internal(&error.to_string()))?;
                crate::number_xxhash64(number)
            }
            Kind::Variant => variant_hash(value!(LargeBinaryArray), work, allocator)?,
            Kind::List(item) => match array.data_type() {
                DataType::List(_) => {
                    let list = carrier::<ListArray>(array)?;
                    let offsets = list.value_offsets();
                    item.list_hash(
                        list.values().as_ref(),
                        offsets[row] as usize..offsets[row + 1] as usize,
                        work,
                        allocator,
                    )?
                }
                DataType::LargeList(_) => {
                    let list = carrier::<LargeListArray>(array)?;
                    let offsets = list.value_offsets();
                    item.list_hash(
                        list.values().as_ref(),
                        offsets[row] as usize..offsets[row + 1] as usize,
                        work,
                        allocator,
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
                    hash = fold_ordered(
                        hash,
                        field
                            .hash(column.as_ref(), row, work, allocator)?
                            .unwrap_or(0),
                    );
                }
                hash
            }
            Kind::Map { key, value } => {
                let map = carrier::<MapArray>(array)?;
                let offsets = map.value_offsets();
                let mut hash = 0_u64;
                for entry in offsets[row] as usize..offsets[row + 1] as usize {
                    let key_hash = key
                        .hash(map.keys().as_ref(), entry, work, allocator)?
                        .unwrap_or(0);
                    let value_hash = value
                        .hash(map.values().as_ref(), entry, work, allocator)?
                        .unwrap_or(0);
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
        allocator: Option<&HostAggregateAllocator>,
    ) -> Result<u64, KernelFailure> {
        let mut hash = 0;
        for row in rows {
            hash = fold_ordered(hash, self.hash(values, row, work, allocator)?.unwrap_or(0));
        }
        Ok(hash)
    }
}

fn variant_hash(
    bytes: &[u8],
    work: &mut ScalarWork<'_, '_>,
    allocator: Option<&HostAggregateAllocator>,
) -> Result<u64, KernelFailure> {
    use novarocks_value_arrays::{ValueFailure, variant::VariantRef};
    let allocator =
        allocator.ok_or_else(|| invalid("checksum VARIANT requires a host allocator"))?;
    let value = VariantRef::from_serialized(bytes).map_err(KernelFailure::from_domain)?;
    let result = crate::variant_value::relation::probe_hash(value, allocator, &mut |_| work.step());
    result.map_err(|error| {
        allocator
            .take_recorded_failure()
            .unwrap_or_else(|| match error {
                ValueFailure::Caller(error) => error,
                ValueFailure::Value(error) => KernelFailure::from(
                    crate::array_projection::ArrayProjectionFailure::Value(error),
                ),
            })
    })
}

fn carrier<T: Array + 'static>(array: &dyn Array) -> Result<&T, KernelFailure> {
    array.as_any().downcast_ref::<T>().ok_or_else(wrong_carrier)
}

fn wrong_carrier() -> KernelFailure {
    invalid("aggregate hash value differs from its prepared hash carrier")
}

#[cfg(test)]
#[path = "approx_distinct_hash_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "checksum_hash_tests.rs"]
mod checksum_hash_tests;
