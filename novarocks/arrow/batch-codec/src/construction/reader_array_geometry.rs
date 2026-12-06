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

//! Pinned Arrow 60.2.0 RecordBatchDecoder public array/header construction.
//! This model reads only the already constructed, verified source schema and the
//! borrowed record metadata; it never authors execution semantics.
use super::reader_geometry::ReaderStructureFailure;
use arrow_array::types::*;
use arrow_array::*;
use arrow_buffer::Buffer;
use arrow_data::ArrayData;
use arrow_schema::{DataType, IntervalUnit, Schema, TimeUnit};
use novarocks_type_contract::owned_resources::{
    layout::{LayoutResourceError, arc_layout},
    profile::LOCKED_TOOLCHAIN,
    vec::original_resize_growth,
};
use std::alloc::Layout;

const INT64_UTF8_VALUE_REPAIRS: &[usize] = &[1, 3];
const UTF8_DICTIONARY_OFFSET_REPAIR: &[usize] = &[1];

pub const INT64_UTF8_RECORD_BODY_ALIGNMENT: usize = std::mem::align_of::<i64>();
pub const INT64_UTF8_DICTIONARY_BODY_ALIGNMENT: usize = std::mem::align_of::<i32>();

/// A single original IPC body can back all remapped long views when each
/// absolute offset fits Arrow's u32 offset and the IPC bytes are native.
pub fn flat_view_remap_fits(bytes: usize) -> bool {
    cfg!(target_endian = "little") && u32::try_from(bytes).is_ok()
}

#[derive(Clone, Copy)]
enum BufferRepair {
    HeadersOnly,
    All,
    Selected(&'static [usize]),
}

#[derive(Clone, Copy)]
enum VecGrowthAccounting {
    AllocationRequests,
    LiveBacking,
}

impl BufferRepair {
    fn models_payload(self) -> bool {
        !matches!(self, Self::HeadersOnly)
    }

    fn covers(self, ordinal: usize) -> bool {
        match self {
            Self::HeadersOnly | Self::All => true,
            Self::Selected(ordinals) => ordinals.contains(&ordinal),
        }
    }
}

fn int64_pair_tail(schema: &Schema) -> Option<&arrow_schema::Field> {
    let [integer, tail] = schema.fields().as_ref() else {
        return None;
    };
    (integer.data_type() == &DataType::Int64).then_some(tail.as_ref())
}

fn is_int64_utf8_dictionary(schema: &Schema) -> bool {
    int64_pair_tail(schema).is_some_and(|tail| {
        matches!(tail.data_type(), DataType::Dictionary(key, value)
            if key.as_ref() == &DataType::Int32 && value.as_ref() == &DataType::Utf8)
    })
}

/// The leading padding that aligns the original Int64 values or dictionary
/// offsets when the owner copies the body to an aligned buffer. Online
/// preflight has already checked all descriptor offsets against the body.
pub fn flat_int64_utf8_body_prefix(
    schema: &Schema,
    batch: arrow_ipc::RecordBatch<'_>,
    kind: crate::DecodeKind,
) -> Result<usize, LayoutResourceError> {
    let alignment = match kind {
        crate::DecodeKind::RecordBatch
            if int64_pair_tail(schema)
                .is_some_and(|field| field.data_type() == &DataType::Utf8View)
                || is_int64_utf8_dictionary(schema) =>
        {
            INT64_UTF8_RECORD_BODY_ALIGNMENT
        }
        crate::DecodeKind::Dictionary { .. } if is_int64_utf8_dictionary(schema) => {
            INT64_UTF8_DICTIONARY_BODY_ALIGNMENT
        }
        _ => return Ok(0),
    };
    let descriptors = batch
        .buffers()
        .filter(|descriptors| descriptors.len() > 1)
        .ok_or(LayoutResourceError::Arithmetic)?;
    // In these layouts the first data buffer follows the validity bitmap.
    let offset = usize::try_from(descriptors.get(1).offset())
        .map_err(|_| LayoutResourceError::Arithmetic)?;
    Ok((alignment - offset % alignment) % alignment)
}

/// Wire-only upper bounds used alongside the canonical view header quote.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FlatUtf8ViewRecordBounds {
    /// Each extra variadic descriptor requires a complete inline IPC Buffer.
    pub variadic_buffers: usize,
    /// Only the Int64 values and 128-bit view records can require a copy.
    pub repair_buffer_descriptors: usize,
}

/// ONE pinned private Bytes/Arc structural upper from the original custody
/// author. Payload storage is excluded; this does not authorize bytes itself.
pub fn original_reader_buffer_header_upper_bound() -> Result<usize, LayoutResourceError> {
    std::mem::size_of::<usize>()
        .checked_mul(8)
        .ok_or(LayoutResourceError::Arithmetic)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReaderArrayHeaderClass {
    Retained,
    Temporary,
}

#[derive(Clone, Copy, Default)]
pub struct FlatFixedRecordBounds {
    pub buffer_descriptors: usize,
    /// The widest single value vector bounds the whole row count even when
    /// the original IPC descriptors overlap.
    pub widest_value_bits: usize,
    /// The logical uncompressed fixed values, with Boolean accounting for
    /// one byte per value and standard Binary for four offset bytes per row.
    /// Binary value payloads are counted separately.
    pub logical_bytes_per_row: usize,
    /// Each exact Binary field adds at most one original body extent of
    /// logical value payload under the decoder's validated monotone offsets.
    pub binary_fields: usize,
}

/// Pure request geometry returned by the same original decoder traversal.
/// No source tree, allocation grant or retained owner is constructed here.
#[derive(Clone, Copy, Default)]
struct ReadNodeFacts {
    logical_null_payload_upper: usize,
}
impl ReadNodeFacts {
    fn bitmap(rows: usize) -> Result<usize, LayoutResourceError> {
        // Union gather uses one-null/one-valid constants even for an empty
        // output with a dictionary child's Some(empty) logical null bitmap.
        rows.checked_add(7)
            .map(|bits| (bits / 8).max(1))
            .and_then(|bytes| bytes.checked_next_multiple_of(64))
            .ok_or(LayoutResourceError::Arithmetic)
    }
    fn add(&mut self, bytes: usize) -> Result<(), LayoutResourceError> {
        self.logical_null_payload_upper = self
            .logical_null_payload_upper
            .checked_add(bytes)
            .ok_or(LayoutResourceError::Arithmetic)?;
        Ok(())
    }
}

pub struct ReaderArrayStructureObserver<'a, H> {
    pub request: &'a mut dyn FnMut(Layout, ReaderArrayHeaderClass) -> Result<(), H>,
    pub opaque: &'a mut dyn FnMut(usize, ReaderArrayHeaderClass) -> Result<(), H>,
    pub work: &'a mut dyn FnMut() -> Result<(), H>,
}
impl<H> ReaderArrayStructureObserver<'_, H> {
    fn step(&mut self) -> Result<(), ReaderStructureFailure<H>> {
        (self.work)().map_err(ReaderStructureFailure::Creator)
    }
    fn layout(
        &mut self,
        layout: Layout,
        class: ReaderArrayHeaderClass,
    ) -> Result<(), ReaderStructureFailure<H>> {
        (self.request)(layout, class).map_err(ReaderStructureFailure::Creator)
    }
    fn array<T>(
        &mut self,
        count: usize,
        class: ReaderArrayHeaderClass,
    ) -> Result<(), ReaderStructureFailure<H>> {
        if count == 0 {
            return Ok(());
        }
        self.layout(
            Layout::array::<T>(count).map_err(|_| LayoutResourceError::Arithmetic)?,
            class,
        )
    }
    fn shared<T>(
        &mut self,
        class: ReaderArrayHeaderClass,
    ) -> Result<(), ReaderStructureFailure<H>> {
        self.layout(arc_layout(Layout::new::<T>())?, class)
    }
    fn pushes<T>(
        &mut self,
        count: usize,
        final_class: ReaderArrayHeaderClass,
    ) -> Result<(), ReaderStructureFailure<H>> {
        self.push_growth::<T>(count, final_class, VecGrowthAccounting::AllocationRequests)
    }

    fn push_growth<T>(
        &mut self,
        count: usize,
        final_class: ReaderArrayHeaderClass,
        accounting: VecGrowthAccounting,
    ) -> Result<(), ReaderStructureFailure<H>> {
        let mut len = 0usize;
        while len < count {
            let next = len.checked_add(1).ok_or(LayoutResourceError::Arithmetic)?;
            let facts = original_resize_growth::<T>(len, len, next)?;
            let target = facts.requested_capacity.min(count);
            if let Some(layout) = facts.requested_backing
                && (matches!(accounting, VecGrowthAccounting::AllocationRequests)
                    || target == count)
            {
                self.layout(
                    layout,
                    if target == count {
                        final_class
                    } else {
                        ReaderArrayHeaderClass::Temporary
                    },
                )?;
            }
            if matches!(accounting, VecGrowthAccounting::AllocationRequests) {
                for _ in len..target {
                    self.step()?;
                }
            } else {
                // Static geometry visits allocation events rather than bytes
                // or value counts supplied by a future, unadmitted frame.
                self.step()?;
            }
            len = target;
        }
        Ok(())
    }

    fn clone_type(
        &mut self,
        ty: &DataType,
        class: ReaderArrayHeaderClass,
    ) -> Result<(), ReaderStructureFailure<H>> {
        self.step()?;
        if let DataType::Dictionary(key, value) = ty {
            self.clone_dictionary_type(key, value, class)?;
        }
        // Every other DataType clone either moves scalar fields or shares its
        // existing Field/Fields/UnionFields/timezone Arc. No source label clone.
        Ok(())
    }

    fn clone_dictionary_type(
        &mut self,
        key: &DataType,
        value: &DataType,
        class: ReaderArrayHeaderClass,
    ) -> Result<(), ReaderStructureFailure<H>> {
        self.layout(Layout::new::<DataType>(), class)?;
        self.clone_type(key, class)?;
        self.layout(Layout::new::<DataType>(), class)?;
        self.clone_type(value, class)
    }

    fn dictionary_body(
        &mut self,
        key: &DataType,
        class: ReaderArrayHeaderClass,
    ) -> Result<(), ReaderStructureFailure<H>> {
        if key == &DataType::Int32 {
            self.shared::<DictionaryArray<Int32Type>>(class)
        } else {
            Err(ReaderStructureFailure::SourceModel(
                "IPC array header source is unsupported",
            ))
        }
    }

    fn union_slots(
        &mut self,
        fields: &arrow_schema::UnionFields,
    ) -> Result<usize, ReaderStructureFailure<H>> {
        let mut maximum = 0usize;
        for (id, _) in fields.iter() {
            self.step()?;
            maximum = maximum.max(usize::try_from(id).map_err(|_| {
                ReaderStructureFailure::SourceModel("IPC Union has negative type id")
            })?);
        }
        maximum
            .checked_add(1)
            .ok_or(LayoutResourceError::Arithmetic.into())
    }
    fn body(
        &mut self,
        ty: &DataType,
        class: ReaderArrayHeaderClass,
    ) -> Result<(), ReaderStructureFailure<H>> {
        macro_rules! shared {
            ($t:ty) => {
                self.shared::<$t>(class)
            };
        }
        match ty {
            DataType::Null => shared!(NullArray),
            DataType::Boolean => shared!(BooleanArray),
            DataType::Int8 => shared!(Int8Array),
            DataType::Int16 => shared!(Int16Array),
            DataType::Int32 => shared!(Int32Array),
            DataType::Int64 => shared!(Int64Array),
            DataType::UInt8 => shared!(UInt8Array),
            DataType::UInt16 => shared!(UInt16Array),
            DataType::UInt32 => shared!(UInt32Array),
            DataType::UInt64 => shared!(UInt64Array),
            DataType::Float16 => shared!(Float16Array),
            DataType::Float32 => shared!(Float32Array),
            DataType::Float64 => shared!(Float64Array),
            DataType::Utf8 => shared!(StringArray),
            DataType::LargeUtf8 => shared!(LargeStringArray),
            DataType::Binary => shared!(BinaryArray),
            DataType::LargeBinary => shared!(LargeBinaryArray),
            DataType::Utf8View => shared!(StringViewArray),
            DataType::BinaryView => shared!(BinaryViewArray),
            DataType::FixedSizeBinary(_) => shared!(FixedSizeBinaryArray),
            DataType::Date32 => shared!(Date32Array),
            DataType::Date64 => shared!(Date64Array),
            DataType::Time32(TimeUnit::Second) => shared!(Time32SecondArray),
            DataType::Time32(TimeUnit::Millisecond) => shared!(Time32MillisecondArray),
            DataType::Time64(TimeUnit::Microsecond) => shared!(Time64MicrosecondArray),
            DataType::Time64(TimeUnit::Nanosecond) => shared!(Time64NanosecondArray),
            DataType::Timestamp(TimeUnit::Second, _) => shared!(TimestampSecondArray),
            DataType::Timestamp(TimeUnit::Millisecond, _) => shared!(TimestampMillisecondArray),
            DataType::Timestamp(TimeUnit::Microsecond, _) => shared!(TimestampMicrosecondArray),
            DataType::Timestamp(TimeUnit::Nanosecond, _) => shared!(TimestampNanosecondArray),
            DataType::Duration(TimeUnit::Second) => shared!(DurationSecondArray),
            DataType::Duration(TimeUnit::Millisecond) => shared!(DurationMillisecondArray),
            DataType::Duration(TimeUnit::Microsecond) => shared!(DurationMicrosecondArray),
            DataType::Duration(TimeUnit::Nanosecond) => shared!(DurationNanosecondArray),
            DataType::Interval(IntervalUnit::YearMonth) => shared!(IntervalYearMonthArray),
            DataType::Interval(IntervalUnit::DayTime) => shared!(IntervalDayTimeArray),
            DataType::Interval(IntervalUnit::MonthDayNano) => shared!(IntervalMonthDayNanoArray),
            DataType::Decimal32(..) => shared!(Decimal32Array),
            DataType::Decimal64(..) => shared!(Decimal64Array),
            DataType::Decimal128(..) => shared!(Decimal128Array),
            DataType::Decimal256(..) => shared!(Decimal256Array),
            DataType::List(_) => shared!(ListArray),
            DataType::LargeList(_) => shared!(LargeListArray),
            DataType::ListView(_) => shared!(ListViewArray),
            DataType::LargeListView(_) => shared!(LargeListViewArray),
            DataType::FixedSizeList(..) => shared!(FixedSizeListArray),
            DataType::Struct(_) => shared!(StructArray),
            DataType::Map(..) => shared!(MapArray),
            DataType::Union(..) => shared!(UnionArray),
            DataType::Dictionary(key, _) => self.dictionary_body(key, class),
            DataType::RunEndEncoded(ends, _) => match ends.data_type() {
                DataType::Int16 => shared!(RunArray<Int16Type>),
                DataType::Int32 => shared!(RunArray<Int32Type>),
                DataType::Int64 => shared!(RunArray<Int64Type>),
                _ => Err(ReaderStructureFailure::SourceModel(
                    "IPC RunArray end type is unsupported",
                )),
            },
            _ => Err(ReaderStructureFailure::SourceModel(
                "IPC array header source is unsupported",
            )),
        }
    }

    fn clone_data(
        &mut self,
        ty: &DataType,
        class: ReaderArrayHeaderClass,
        variadic: &mut impl Iterator<Item = i64>,
    ) -> Result<(), ReaderStructureFailure<H>> {
        // ArrayRef::into_data delegates to the original array's to_data.
        // Its type moves to the new make_array result; variable Buffer tables
        // are consumed/dropped unless the specific public array adopts them.
        self.clone_type(ty, class)?;
        match ty {
            DataType::Null => {}
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Binary | DataType::LargeBinary => {
                self.array::<Buffer>(2, ReaderArrayHeaderClass::Temporary)?
            }
            DataType::List(field) | DataType::LargeList(field) | DataType::Map(field, _) => {
                self.array::<Buffer>(1, ReaderArrayHeaderClass::Temporary)?;
                self.array::<ArrayData>(1, ReaderArrayHeaderClass::Temporary)?;
                self.clone_data(field.data_type(), class, variadic)?;
            }
            DataType::FixedSizeList(field, _) => {
                self.array::<ArrayData>(1, ReaderArrayHeaderClass::Temporary)?;
                self.clone_data(field.data_type(), class, variadic)?;
            }
            DataType::ListView(field) | DataType::LargeListView(field) => {
                self.array::<Buffer>(2, ReaderArrayHeaderClass::Temporary)?;
                self.array::<ArrayData>(1, ReaderArrayHeaderClass::Temporary)?;
                self.clone_data(field.data_type(), class, variadic)?;
            }
            DataType::Struct(fields) => {
                // to_data first clones StructArray's actual children Vec.
                self.array::<ArrayRef>(fields.len(), ReaderArrayHeaderClass::Temporary)?;
                if !LOCKED_TOOLCHAIN {
                    return Err(ReaderStructureFailure::SourceModel(
                        "IPC Struct in-place collection model drift",
                    ));
                }
                // StructArray::to_data collects a TrustedLen slice/map into
                // Vec<ArrayData>; StructArray::from(ArrayData) maps that owned
                // Vec into Vec<ArrayRef>. Pinned std may adopt/shrink it.
                let bytes = Layout::array::<ArrayData>(fields.len())
                    .map_err(|_| LayoutResourceError::Arithmetic)?
                    .size();
                let same_alignment =
                    std::mem::align_of::<ArrayData>() == std::mem::align_of::<ArrayRef>();
                let can_adopt = same_alignment
                    && std::mem::size_of::<ArrayData>() >= std::mem::size_of::<ArrayRef>();
                if can_adopt && bytes % std::mem::size_of::<ArrayRef>() == 0 {
                    self.array::<ArrayData>(fields.len(), class)?;
                } else {
                    self.array::<ArrayData>(fields.len(), ReaderArrayHeaderClass::Temporary)?;
                    let count = if can_adopt {
                        bytes / std::mem::size_of::<ArrayRef>()
                    } else {
                        fields.len()
                    };
                    self.array::<ArrayRef>(count, class)?;
                }
                for field in fields {
                    self.clone_data(field.data_type(), class, variadic)?;
                }
            }
            DataType::Dictionary(_, values) => {
                self.array::<Buffer>(1, ReaderArrayHeaderClass::Temporary)?;
                self.array::<ArrayData>(1, ReaderArrayHeaderClass::Temporary)?;
                self.clone_data(values, class, variadic)?;
            }
            DataType::Union(fields, mode) => {
                let slots = self.union_slots(fields)?;
                self.array::<Option<ArrayRef>>(slots, ReaderArrayHeaderClass::Temporary)?;
                self.array::<Buffer>(
                    if *mode == arrow_schema::UnionMode::Dense {
                        2
                    } else {
                        1
                    },
                    ReaderArrayHeaderClass::Temporary,
                )?;
                // UnionFields::iter exposes an opaque non-TrustedLen iterator;
                // its exact lower size hint enters the original minimum reserve.
                let minimum = original_resize_growth::<ArrayData>(0, 0, 1)?.requested_capacity;
                if !fields.is_empty() {
                    self.array::<ArrayData>(
                        fields.len().max(minimum),
                        ReaderArrayHeaderClass::Temporary,
                    )?;
                }
                for (_, field) in fields.iter() {
                    self.clone_data(field.data_type(), class, variadic)?;
                }
            }
            DataType::RunEndEncoded(ends, values) => {
                self.array::<ArrayData>(2, ReaderArrayHeaderClass::Temporary)?;
                self.clone_data(ends.data_type(), class, variadic)?;
                self.clone_data(values.data_type(), class, variadic)?;
            }
            DataType::Utf8View | DataType::BinaryView => {
                let count = usize::try_from(variadic.next().ok_or(
                    ReaderStructureFailure::SourceModel("IPC source variadic count missing"),
                )?)
                .map_err(|_| LayoutResourceError::Arithmetic)?;
                // ByteViewArray::to_data clones the shared buffer slice into a
                // Vec, then inserts its view buffer at zero using original grow.
                self.array::<Buffer>(count, ReaderArrayHeaderClass::Temporary)?;
                let growth = original_resize_growth::<Buffer>(
                    count,
                    count,
                    count
                        .checked_add(1)
                        .ok_or(LayoutResourceError::Arithmetic)?,
                )?;
                if let Some(layout) = growth.requested_backing {
                    self.layout(layout, ReaderArrayHeaderClass::Temporary)?;
                }
            }
            _ => self.array::<Buffer>(1, ReaderArrayHeaderClass::Temporary)?,
        }
        Ok(())
    }
    fn make_data(
        &mut self,
        ty: &DataType,
        class: ReaderArrayHeaderClass,
        variadic: &mut impl Iterator<Item = i64>,
    ) -> Result<(), ReaderStructureFailure<H>> {
        self.step()?;
        // These constructors consume the already modelled ArrayData tables;
        // they do not allocate another buffer payload or clone the DataType.
        match ty {
            DataType::List(field)
            | DataType::LargeList(field)
            | DataType::FixedSizeList(field, _)
            | DataType::ListView(field)
            | DataType::LargeListView(field) => {
                self.make_data(field.data_type(), class, variadic)?
            }
            DataType::Map(field, _) => {
                self.make_inline_struct(field.data_type(), class, variadic)?
            }
            DataType::Struct(fields) => {
                for field in fields {
                    self.make_data(field.data_type(), class, variadic)?;
                }
            }
            DataType::Dictionary(_, values) => self.make_data(values, class, variadic)?,
            DataType::Union(fields, _) => {
                let slots = self.union_slots(fields)?;
                self.array::<Option<ArrayRef>>(slots, class)?;
                for (_, field) in fields.iter() {
                    self.make_data(field.data_type(), class, variadic)?;
                }
            }
            DataType::RunEndEncoded(_, values) => {
                // RunArray consumes the run-end buffer into inline ScalarBuffer;
                // only its value child passes through make_array.
                self.make_data(values.data_type(), class, variadic)?;
            }
            DataType::Utf8View | DataType::BinaryView => {
                let count = usize::try_from(variadic.next().ok_or(
                    ReaderStructureFailure::SourceModel("IPC source variadic count missing"),
                )?)
                .map_err(|_| LayoutResourceError::Arithmetic)?;
                // From<ArrayData> consumes the view buffer, then collects the
                // remaining owning IntoIter directly into a real Arc<[Buffer]>.
                self.layout(
                    arc_layout(
                        Layout::array::<Buffer>(count)
                            .map_err(|_| LayoutResourceError::Arithmetic)?,
                    )?,
                    class,
                )?;
            }
            _ => {}
        }
        self.body(ty, class)
    }
    fn make_inline_struct(
        &mut self,
        ty: &DataType,
        class: ReaderArrayHeaderClass,
        variadic: &mut impl Iterator<Item = i64>,
    ) -> Result<(), ReaderStructureFailure<H>> {
        let DataType::Struct(fields) = ty else {
            return Err(ReaderStructureFailure::SourceModel(
                "IPC Map entries are not a Struct",
            ));
        };
        // MapArray::from(ArrayData) converts its child directly into inline
        // StructArray. Its children are make_array results, but entries has no
        // extra Arc allocation. clone_data already models the adopted table.
        for field in fields {
            self.make_data(field.data_type(), class, variadic)?;
        }
        Ok(())
    }
    fn private_headers(
        &mut self,
        count: usize,
        class: ReaderArrayHeaderClass,
    ) -> Result<(), ReaderStructureFailure<H>> {
        if count == 0 {
            return Ok(());
        }
        let bytes = original_reader_buffer_header_upper_bound()?
            .checked_mul(count)
            .ok_or(LayoutResourceError::Arithmetic)?;
        (self.opaque)(bytes, class).map_err(ReaderStructureFailure::Creator)
    }
    fn buffer_branches(
        &mut self,
        batch: arrow_ipc::RecordBatch<'_>,
        body: &[u8],
        class: ReaderArrayHeaderClass,
        repair: BufferRepair,
    ) -> Result<(), ReaderStructureFailure<H>> {
        let Some(buffers) = batch.buffers() else {
            return Ok(());
        };
        for (ordinal, buffer) in buffers.iter().enumerate() {
            self.step()?;
            let start =
                usize::try_from(buffer.offset()).map_err(|_| LayoutResourceError::Arithmetic)?;
            let len =
                usize::try_from(buffer.length()).map_err(|_| LayoutResourceError::Arithmetic)?;
            let end = start
                .checked_add(len)
                .ok_or(LayoutResourceError::Arithmetic)?;
            let source = body
                .get(start..end)
                .ok_or(ReaderStructureFailure::SourceModel(
                    "IPC buffer extent exceeds original message body",
                ))?;
            if repair.covers(ordinal) {
                self.private_headers(1, class)?;
                if repair.models_payload() {
                    // Repairable descriptors can overlap and still need
                    // independent copies. Buffer::from_slice_ref rounds to
                    // 64 bytes. Empty offset reconstruction needs at most
                    // eight bytes instead of an alignment copy.
                    let bytes = len
                        .max(8)
                        .checked_next_multiple_of(64)
                        .ok_or(LayoutResourceError::Arithmetic)?;
                    (self.opaque)(bytes, class).map_err(ReaderStructureFailure::Creator)?;
                }
            }
            if batch.compression().is_some() && !source.is_empty() {
                let prefix: [u8; 8] = source
                    .get(..8)
                    .ok_or(ReaderStructureFailure::SourceModel(
                        "IPC compressed buffer prefix missing",
                    ))?
                    .try_into()
                    .expect("checked extent");
                let length = i64::from_le_bytes(prefix);
                if length >= 0 {
                    // Same original decompression branch: empty Buffer or
                    // decompressed Vec adoption creates exactly one Bytes Arc.
                    // No decompressed payload bytes are invoiced here.
                    self.private_headers(1, class)?;
                }
            }
        }
        Ok(())
    }
    pub fn dictionary_delta(
        &mut self,
        schema: &Schema,
        id: i64,
    ) -> Result<(), ReaderStructureFailure<H>> {
        fn find(field: &arrow_schema::Field, id: i64) -> Option<&DataType> {
            #[expect(
                deprecated,
                reason = "Arrow 60.1 readers still use Field dictionary IDs; the prepared recipe reconstructs the same IDs"
            )]
            if field.dict_id() == Some(id)
                && let DataType::Dictionary(_, value) = field.data_type()
            {
                return Some(value);
            }
            match field.data_type() {
                DataType::Struct(fields) => fields.iter().find_map(|field| find(field, id)),
                DataType::Union(fields, _) => fields.iter().find_map(|(_, field)| find(field, id)),
                DataType::List(field)
                | DataType::LargeList(field)
                | DataType::ListView(field)
                | DataType::LargeListView(field)
                | DataType::FixedSizeList(field, _)
                | DataType::Map(field, _)
                | DataType::RunEndEncoded(_, field) => find(field, id),
                _ => None,
            }
        }
        self.step()?;
        let ty = schema
            .fields()
            .iter()
            .find_map(|field| find(field, id))
            .ok_or(ReaderStructureFailure::SourceModel(
                "IPC delta dictionary source missing",
            ))?;
        if !matches!(ty, DataType::Utf8 | DataType::LargeUtf8) {
            return Err(ReaderStructureFailure::SourceModel(
                "IPC delta values source is unsupported",
            ));
        }
        // The original concat_bytes uses GenericByteBuilder::finish, NOT
        // MutableArrayData: two adopted data headers and at most one null
        // header. Its payload Vecs are unchanged original backing.
        self.private_headers(3, ReaderArrayHeaderClass::Retained)?;
        self.pushes::<Buffer>(2, ReaderArrayHeaderClass::Temporary)?;
        self.body(ty, ReaderArrayHeaderClass::Temporary)
    }
    fn possible_vector<T>(&mut self, bound: usize) -> Result<(), ReaderStructureFailure<H>> {
        // Number of null-bearing children is unknown before the original
        // decoder. ONE original Vec growth envelope for at most this source
        // field count is an opaque operation bound, not actual Vec capacity.
        let (mut length, mut capacity, mut bytes) = (0usize, 0usize, 0usize);
        while length < bound {
            self.step()?;
            let next = length
                .checked_add(1)
                .ok_or(LayoutResourceError::Arithmetic)?;
            let growth = original_resize_growth::<T>(length, capacity, next)?;
            if let Some(layout) = growth.requested_backing {
                bytes = bytes
                    .checked_add(layout.size())
                    .ok_or(LayoutResourceError::Arithmetic)?;
            }
            length = next;
            capacity = growth.requested_capacity;
        }
        if bytes != 0 {
            (self.opaque)(bytes, ReaderArrayHeaderClass::Temporary)
                .map_err(ReaderStructureFailure::Creator)?;
        }
        Ok(())
    }
    fn logical_null_headers(&mut self, ty: &DataType) -> Result<(), ReaderStructureFailure<H>> {
        self.step()?;
        match ty {
            DataType::Null => self.private_headers(1, ReaderArrayHeaderClass::Temporary)?,
            DataType::Dictionary(_, values) => {
                // Installed dictionaries have scalar string values. The
                // original values logical_nulls is a cheap borrowed clone;
                // key/value combination can create one BooleanBuffer header.
                if !matches!(values.as_ref(), DataType::Utf8 | DataType::LargeUtf8) {
                    return Err(ReaderStructureFailure::SourceModel(
                        "IPC logical-null dictionary values unsupported",
                    ));
                }
                self.private_headers(1, ReaderArrayHeaderClass::Temporary)?;
            }
            DataType::RunEndEncoded(_, values) => {
                self.logical_null_headers(values.data_type())?;
                self.private_headers(1, ReaderArrayHeaderClass::Temporary)?;
            }
            DataType::Union(fields, mode) => {
                for (_, field) in fields.iter() {
                    self.logical_null_headers(field.data_type())?;
                }
                if fields.len() == 1 {
                    // Single sparse field just returns its original logical
                    // NullBuffer. Dense remapping uses original gather only.
                    if *mode == arrow_schema::UnionMode::Dense {
                        self.private_headers(3, ReaderArrayHeaderClass::Temporary)?;
                        self.array::<(i8, arrow_buffer::NullBuffer)>(
                            1,
                            ReaderArrayHeaderClass::Temporary,
                        )?;
                    }
                } else if !fields.is_empty() {
                    // Dense gather creates one-null, one-valid and result
                    // buffers. Sparse mask strategies need no more headers.
                    self.private_headers(3, ReaderArrayHeaderClass::Temporary)?;
                    self.possible_vector::<(i8, arrow_buffer::NullBuffer)>(fields.len())?;
                    if *mode == arrow_schema::UnionMode::Dense {
                        return Ok(());
                    }
                    // Sparse helper temporary bit-chunk tables and its optional
                    // without-null IDs table are actual public element types.
                    self.possible_vector::<(i8, arrow_buffer::bit_chunk_iterator::BitChunks<'_>)>(
                        fields.len(),
                    )?;
                    self.possible_vector::<(i8, arrow_buffer::bit_chunk_iterator::BitChunkIterator<'_>)>(fields.len())?;
                    self.possible_vector::<i8>(fields.len())?;
                    // Optional skip-fully-null strategy creates two unique-ID
                    // HashSets. Reuse the SAME original RawTable upper model.
                    let work = &mut *self.work;
                    let upper = novarocks_type_contract::owned_resources::hashmap::incremental_insert_allocation_upper_bound_observed::<i8, (), ReaderStructureFailure<H>>(
                        fields.len(), || work().map_err(ReaderStructureFailure::Creator),
                    )?;
                    let upper = upper
                        .checked_mul(2)
                        .ok_or(LayoutResourceError::Arithmetic)?;
                    (self.opaque)(upper, ReaderArrayHeaderClass::Temporary)
                        .map_err(ReaderStructureFailure::Creator)?;
                }
            }
            // Every other actual Array logical_nulls path shares its existing
            // physical NullBuffer, with no new heap header.
            _ => {}
        }
        Ok(())
    }
    fn logical_null_payload(
        &mut self,
        facts: ReadNodeFacts,
    ) -> Result<(), ReaderStructureFailure<H>> {
        if facts.logical_null_payload_upper != 0 {
            (self.opaque)(
                facts.logical_null_payload_upper,
                ReaderArrayHeaderClass::Temporary,
            )
            .map_err(ReaderStructureFailure::Creator)?;
        }
        Ok(())
    }
    fn validation_null_headers(&mut self, ty: &DataType) -> Result<(), ReaderStructureFailure<H>> {
        // ArrayDataBuilder::validate_data calls validate_nulls once for its
        // own root. It does not recurse child validate_nulls: child data has
        // already passed its separate original decoder constructor.
        if let DataType::FixedSizeList(field, _) = ty
            && !field.is_nullable()
        {
            self.private_headers(1, ReaderArrayHeaderClass::Temporary)?;
        }
        Ok(())
    }
    fn dictionary_layout_tables(
        &mut self,
        value: &DataType,
    ) -> Result<(), ReaderStructureFailure<H>> {
        self.step()?;
        self.array::<arrow_data::BufferSpec>(1, ReaderArrayHeaderClass::Temporary)?;
        self.data_layout_table(value)
    }

    fn data_layout_table(&mut self, ty: &DataType) -> Result<(), ReaderStructureFailure<H>> {
        if let DataType::Dictionary(_, value) = ty {
            return self.dictionary_layout_tables(value);
        }
        self.step()?;
        // ArrayData::align_buffers and validate call arrow_data::layout at
        // every real ArrayData child. The public BufferSpec Vec is temporary;
        // observing it neither parses values nor creates a replacement layout.
        let count = match ty {
            DataType::Null
            | DataType::Struct(_)
            | DataType::FixedSizeList(..)
            | DataType::RunEndEncoded(..) => 0,
            DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::ListView(_)
            | DataType::LargeListView(_) => 2,
            DataType::Union(_, mode) if *mode == arrow_schema::UnionMode::Dense => 2,
            _ => 1,
        };
        self.array::<arrow_data::BufferSpec>(count, ReaderArrayHeaderClass::Temporary)?;
        match ty {
            DataType::List(field)
            | DataType::LargeList(field)
            | DataType::FixedSizeList(field, _)
            | DataType::ListView(field)
            | DataType::LargeListView(field)
            | DataType::Map(field, _) => self.data_layout_table(field.data_type())?,
            DataType::Struct(fields) => {
                for field in fields {
                    self.data_layout_table(field.data_type())?;
                }
            }
            DataType::Union(fields, _) => {
                for (_, field) in fields.iter() {
                    self.data_layout_table(field.data_type())?;
                }
            }
            DataType::RunEndEncoded(ends, value) => {
                self.data_layout_table(ends.data_type())?;
                self.data_layout_table(value.data_type())?;
            }
            _ => {}
        }
        Ok(())
    }
    fn data_builder_tables(&mut self, ty: &DataType) -> Result<(), ReaderStructureFailure<H>> {
        // Real builder uses align_buffers(true), then validate_data. Child
        // validation invokes validate recursively via get_valid_child_data.
        self.data_layout_table(ty)?;
        self.data_layout_table(ty)?;
        self.validation_null_headers(ty)
    }
    fn read_dictionary_node(
        &mut self,
        key: &DataType,
        values: &DataType,
        present: bool,
        class: ReaderArrayHeaderClass,
    ) -> Result<(), ReaderStructureFailure<H>> {
        if !present {
            // An omitted dictionary authors its empty values array before
            // the same to_data/make_array route as a present dictionary.
            self.private_headers(2, ReaderArrayHeaderClass::Retained)?;
            self.private_headers(1, ReaderArrayHeaderClass::Temporary)?;
            self.array::<Buffer>(2, ReaderArrayHeaderClass::Temporary)?;
            self.body(values, ReaderArrayHeaderClass::Temporary)?;
        }
        self.clone_data(values, class, &mut std::iter::empty())?;
        self.make_data(values, class, &mut std::iter::empty())?;
        self.pushes::<Buffer>(1, ReaderArrayHeaderClass::Temporary)?;
        self.pushes::<ArrayData>(1, ReaderArrayHeaderClass::Temporary)?;
        self.step()?;
        self.clone_dictionary_type(key, values, class)?;
        self.dictionary_layout_tables(values)?;
        self.dictionary_layout_tables(values)?;
        self.dictionary_body(key, class)
    }

    fn read_view_buffers(
        &mut self,
        extra: usize,
        class: ReaderArrayHeaderClass,
        accounting: VecGrowthAccounting,
    ) -> Result<(), ReaderStructureFailure<H>> {
        let all = extra
            .checked_add(2)
            .ok_or(LayoutResourceError::Arithmetic)?;
        self.push_growth::<Buffer>(all, ReaderArrayHeaderClass::Temporary, accounting)?;
        self.array::<Buffer>(all - 1, ReaderArrayHeaderClass::Temporary)?;
        self.layout(
            arc_layout(
                Layout::array::<Buffer>(extra).map_err(|_| LayoutResourceError::Arithmetic)?,
            )?,
            class,
        )
    }

    fn finish_read_node(
        &mut self,
        ty: &DataType,
        class: ReaderArrayHeaderClass,
    ) -> Result<(), ReaderStructureFailure<H>> {
        self.clone_type(ty, class)?;
        if !matches!(ty, DataType::Null) {
            self.data_builder_tables(ty)?;
        }
        self.body(ty, class)
    }

    fn read_node(
        &mut self,
        field: &arrow_schema::Field,
        class: ReaderArrayHeaderClass,
        node_rows: &mut Option<impl Iterator<Item = i64>>,
        variadic: &mut (impl Iterator<Item = i64> + Clone),
        dictionary_present: &mut impl FnMut(i64) -> Result<bool, H>,
    ) -> Result<ReadNodeFacts, ReaderStructureFailure<H>> {
        self.step()?;
        // Header-only users keep the original traversal/callback sequence and
        // never consume FieldNode lengths. Online uses this same DFS once.
        let bitmap_upper = match node_rows.as_mut() {
            Some(rows) => {
                let rows = rows.next().ok_or(ReaderStructureFailure::SourceModel(
                    "IPC array header FieldNode is missing",
                ))?;
                Some(ReadNodeFacts::bitmap(
                    usize::try_from(rows).map_err(|_| LayoutResourceError::Arithmetic)?,
                )?)
            }
            None => None,
        };
        let mut facts = ReadNodeFacts::default();
        let ty = field.data_type();
        match ty {
            DataType::Struct(fields) => {
                for field in fields {
                    let child =
                        self.read_node(field, class, node_rows, variadic, dictionary_present)?;
                    if bitmap_upper.is_some() && !field.is_nullable() {
                        // Borrow the original header author, then fund only
                        // this actual child's independently synthesized bytes.
                        self.logical_null_headers(field.data_type())?;
                        self.logical_null_payload(child)?;
                    }
                }
                self.pushes::<ArrayRef>(fields.len(), class)?;
                if bitmap_upper.is_none() {
                    for field in fields {
                        if !field.is_nullable() {
                            self.logical_null_headers(field.data_type())?;
                        }
                    }
                }
                self.body(ty, class)?;
                return Ok(facts);
            }
            DataType::Union(fields, mode) => {
                self.array::<ArrayRef>(fields.len(), ReaderArrayHeaderClass::Temporary)?;
                let mut child_variadic = variadic.clone();
                for (_, field) in fields.iter() {
                    let child = self.read_node(
                        field,
                        ReaderArrayHeaderClass::Temporary,
                        node_rows,
                        variadic,
                        dictionary_present,
                    )?;
                    facts.add(child.logical_null_payload_upper)?;
                }
                if let Some(bytes) = bitmap_upper {
                    // Same 0/3 branches as the original header author. Dense
                    // gather needs two one-bit constants and its result;
                    // sparse chunk collection can retain old + at most twice
                    // that backing when it appends one final remainder.
                    let outputs = usize::from(
                        fields.len() > 1
                            || (fields.len() == 1 && *mode == arrow_schema::UnionMode::Dense),
                    ) * 3;
                    facts.add(
                        bytes
                            .checked_mul(outputs)
                            .ok_or(LayoutResourceError::Arithmetic)?,
                    )?;
                }
                let slots = self.union_slots(fields)?;
                self.array::<i32>(slots, ReaderArrayHeaderClass::Temporary)?;
                // try_new delegates new_unchecked: original add_buffer Vec,
                // owning children into_data collection, then Self::from(data).
                self.pushes::<Buffer>(
                    if *mode == arrow_schema::UnionMode::Dense {
                        2
                    } else {
                        1
                    },
                    ReaderArrayHeaderClass::Temporary,
                )?;
                self.array::<ArrayData>(fields.len(), ReaderArrayHeaderClass::Temporary)?;
                let mut make_variadic = child_variadic.clone();
                for (_, field) in fields.iter() {
                    self.clone_data(field.data_type(), class, &mut child_variadic)?;
                }
                self.array::<Option<ArrayRef>>(slots, class)?;
                for (_, field) in fields.iter() {
                    self.make_data(field.data_type(), class, &mut make_variadic)?;
                }
                self.body(ty, class)?;
                return Ok(facts);
            }
            DataType::List(child)
            | DataType::LargeList(child)
            | DataType::Map(child, _)
            | DataType::FixedSizeList(child, _)
            | DataType::ListView(child)
            | DataType::LargeListView(child) => {
                let mut clone_variadic = variadic.clone();
                self.read_node(
                    child,
                    ReaderArrayHeaderClass::Temporary,
                    node_rows,
                    variadic,
                    dictionary_present,
                )?;
                let mut make_variadic = clone_variadic.clone();
                self.clone_data(child.data_type(), class, &mut clone_variadic)?;
                if matches!(ty, DataType::Map(..)) {
                    self.make_inline_struct(child.data_type(), class, &mut make_variadic)?;
                } else {
                    self.make_data(child.data_type(), class, &mut make_variadic)?;
                }
                if !matches!(ty, DataType::FixedSizeList(..)) {
                    self.pushes::<Buffer>(
                        if matches!(ty, DataType::ListView(_) | DataType::LargeListView(_)) {
                            2
                        } else {
                            1
                        },
                        ReaderArrayHeaderClass::Temporary,
                    )?;
                }
                self.pushes::<ArrayData>(1, ReaderArrayHeaderClass::Temporary)?;
            }
            DataType::Dictionary(key, values) => {
                if let Some(bytes) = bitmap_upper {
                    facts.add(bytes)?;
                }
                #[expect(
                    deprecated,
                    reason = "Arrow 60.1 readers still use Field dictionary IDs; the prepared recipe reconstructs the same IDs"
                )]
                let id = field.dict_id().ok_or(ReaderStructureFailure::SourceModel(
                    "IPC dictionary occurrence id missing",
                ))?;
                self.read_dictionary_node(
                    key,
                    values,
                    dictionary_present(id).map_err(ReaderStructureFailure::Creator)?,
                    class,
                )?;
                return Ok(facts);
            }
            DataType::RunEndEncoded(ends, values) => {
                self.read_node(
                    ends,
                    ReaderArrayHeaderClass::Temporary,
                    node_rows,
                    variadic,
                    dictionary_present,
                )?;
                let mut clone_variadic = variadic.clone();
                let values_facts = self.read_node(
                    values,
                    ReaderArrayHeaderClass::Temporary,
                    node_rows,
                    variadic,
                    dictionary_present,
                )?;
                facts.add(values_facts.logical_null_payload_upper)?;
                if let Some(bytes) = bitmap_upper {
                    facts.add(bytes)?;
                }
                // The initial run-end PrimitiveArray is temporary. Its to_data
                // buffer table is consumed inline by RunArray::from, without
                // constructing another PrimitiveArray Arc.
                self.clone_data(ends.data_type(), class, &mut std::iter::empty())?;
                let mut make_variadic = clone_variadic.clone();
                self.clone_data(values.data_type(), class, &mut clone_variadic)?;
                self.make_data(values.data_type(), class, &mut make_variadic)?;
                self.pushes::<ArrayData>(2, ReaderArrayHeaderClass::Temporary)?;
            }
            DataType::Null => {
                if let Some(bytes) = bitmap_upper {
                    facts.add(bytes)?;
                }
            }
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Binary | DataType::LargeBinary => {
                self.array::<Buffer>(2, ReaderArrayHeaderClass::Temporary)?
            }
            DataType::Utf8View | DataType::BinaryView => {
                let extra = usize::try_from(variadic.next().ok_or(
                    ReaderStructureFailure::SourceModel("IPC variadic count missing"),
                )?)
                .map_err(|_| LayoutResourceError::Arithmetic)?;
                self.read_view_buffers(extra, class, VecGrowthAccounting::AllocationRequests)?;
            }
            _ => self.pushes::<Buffer>(1, ReaderArrayHeaderClass::Temporary)?,
        }
        self.finish_read_node(ty, class)?;
        Ok(facts)
    }
    fn dictionary_value_in_field<'a>(
        &mut self,
        field: &'a arrow_schema::Field,
        id: i64,
    ) -> Result<Option<&'a DataType>, ReaderStructureFailure<H>> {
        self.step()?;
        #[expect(
            deprecated,
            reason = "Arrow IPC readers use Field dictionary IDs; the prepared recipe reconstructs the same IDs"
        )]
        if field.dict_id() == Some(id)
            && let DataType::Dictionary(_, value) = field.data_type()
        {
            return Ok(Some(value));
        }
        self.dictionary_value_in_children(field.data_type(), id)
    }

    fn dictionary_value_in_children<'a>(
        &mut self,
        ty: &'a DataType,
        id: i64,
    ) -> Result<Option<&'a DataType>, ReaderStructureFailure<H>> {
        match ty {
            DataType::Struct(fields) => {
                for child in fields {
                    if let Some(value) = self.dictionary_value_in_field(child, id)? {
                        return Ok(Some(value));
                    }
                }
            }
            DataType::Union(fields, _) => {
                for (_, child) in fields.iter() {
                    if let Some(value) = self.dictionary_value_in_field(child, id)? {
                        return Ok(Some(value));
                    }
                }
            }
            DataType::List(field)
            | DataType::LargeList(field)
            | DataType::ListView(field)
            | DataType::LargeListView(field)
            | DataType::FixedSizeList(field, _)
            | DataType::Map(field, _)
            | DataType::RunEndEncoded(_, field) => {
                return self.dictionary_value_in_field(field, id);
            }
            DataType::Dictionary(_, value) => return self.dictionary_value_in_children(value, id),
            _ => {}
        }
        Ok(None)
    }

    pub fn dictionary_batch(
        &mut self,
        schema: &Schema,
        id: i64,
        batch: arrow_ipc::RecordBatch<'_>,
        body: &[u8],
    ) -> Result<(), ReaderStructureFailure<H>> {
        self.dictionary_batch_inner(schema, id, batch, body, false)
    }
    /// Online decoding additionally preadmits alignment repair payloads. The
    /// existing constant/provider observer keeps its independent byte policy.
    pub fn dictionary_batch_with_repair_payload(
        &mut self,
        schema: &Schema,
        id: i64,
        batch: arrow_ipc::RecordBatch<'_>,
        body: &[u8],
    ) -> Result<(), ReaderStructureFailure<H>> {
        self.dictionary_batch_inner(schema, id, batch, body, true)
    }
    fn dictionary_batch_inner(
        &mut self,
        schema: &Schema,
        id: i64,
        batch: arrow_ipc::RecordBatch<'_>,
        body: &[u8],
        repair_payload: bool,
    ) -> Result<(), ReaderStructureFailure<H>> {
        let repair = if !repair_payload {
            BufferRepair::HeadersOnly
        } else if batch.compression().is_none() && is_int64_utf8_dictionary(schema) {
            BufferRepair::Selected(UTF8_DICTIONARY_OFFSET_REPAIR)
        } else {
            BufferRepair::All
        };
        self.buffer_branches(batch, body, ReaderArrayHeaderClass::Retained, repair)?;
        // Arrow IPC finds the first matching field by borrowing the schema tree.
        // The lookup only incurs traversal work and stops at the first match.
        let mut value = None;
        for field in schema.fields() {
            value = self.dictionary_value_in_field(field, id)?;
            if value.is_some() {
                break;
            }
        }
        let value = value.ok_or(ReaderStructureFailure::SourceModel(
            "IPC dictionary id has no source field",
        ))?;
        if !matches!(value, DataType::Utf8 | DataType::LargeUtf8) {
            return Err(ReaderStructureFailure::SourceModel(
                "IPC dictionary values source is unsupported",
            ));
        }
        self.dictionary_values_headers(value)
    }

    fn dictionary_values_headers(
        &mut self,
        value: &DataType,
    ) -> Result<(), ReaderStructureFailure<H>> {
        // get_dictionary_values authors a genuine one-column temporary schema
        // with an empty label and the source value DataType. No metadata or
        // execution semantic declaration is read/recreated here.
        self.array::<arrow_schema::Field>(1, ReaderArrayHeaderClass::Temporary)?;
        self.shared::<arrow_schema::Field>(ReaderArrayHeaderClass::Temporary)?;
        // Vec<Field> in-place collect shrinks to Vec<FieldRef> before Arc slice.
        self.array::<arrow_schema::FieldRef>(1, ReaderArrayHeaderClass::Temporary)?;
        self.layout(
            arc_layout(
                Layout::array::<arrow_schema::FieldRef>(1)
                    .map_err(|_| LayoutResourceError::Arithmetic)?,
            )?,
            ReaderArrayHeaderClass::Temporary,
        )?;
        self.shared::<Schema>(ReaderArrayHeaderClass::Temporary)?;
        self.array::<Buffer>(2, ReaderArrayHeaderClass::Temporary)?;
        self.data_builder_tables(value)?;
        self.body(value, ReaderArrayHeaderClass::Temporary)?;
        self.pushes::<ArrayRef>(1, ReaderArrayHeaderClass::Temporary)
    }

    pub fn record_batch(
        &mut self,
        schema: &Schema,
        batch: arrow_ipc::RecordBatch<'_>,
        body: &[u8],
        root_class: ReaderArrayHeaderClass,
        dictionary_present: impl FnMut(i64) -> Result<bool, H>,
    ) -> Result<(), ReaderStructureFailure<H>> {
        self.record_batch_inner(schema, batch, body, root_class, dictionary_present, false)
    }

    /// Header and scratch requests for a flat fixed-width batch can be
    /// described before any message arrives. The caller prices buffer
    /// payloads separately from the admitted wire length.
    pub fn flat_fixed_record_batch_headers(
        &mut self,
        schema: &Schema,
    ) -> Result<FlatFixedRecordBounds, ReaderStructureFailure<H>> {
        self.flat_record_batch_headers(schema, false)
    }

    /// Apply the same header and scratch model to flat fixed-width fields
    /// and standard 32-bit-offset Binary fields. Binary offsets and value
    /// buffers participate in the same descriptor envelope as fixed fields.
    pub fn flat_record_batch_headers_with_binary(
        &mut self,
        schema: &Schema,
    ) -> Result<FlatFixedRecordBounds, ReaderStructureFailure<H>> {
        self.flat_record_batch_headers(schema, true)
    }

    fn flat_record_batch_headers(
        &mut self,
        schema: &Schema,
        include_binary: bool,
    ) -> Result<FlatFixedRecordBounds, ReaderStructureFailure<H>> {
        use crate::record_geometry::{Layout as ValueLayout, layout};

        let class = ReaderArrayHeaderClass::Temporary;
        let fields = schema.fields();
        self.flat_preflight_tables(fields.len())?;
        let mut bounds = FlatFixedRecordBounds::default();
        let mut rows = None::<std::iter::Empty<i64>>;
        let mut variadic = std::iter::empty();
        for field in fields {
            let (descriptors, bits, logical) = match layout(field.data_type()) {
                Ok(ValueLayout::Null) => (0, 0, 0),
                Ok(ValueLayout::Bits) => (2, 1, 1),
                Ok(ValueLayout::Fixed(width)) => (
                    2,
                    width
                        .checked_mul(8)
                        .ok_or(LayoutResourceError::Arithmetic)?,
                    width,
                ),
                Ok(ValueLayout::Offsets(width @ 4))
                    if include_binary && field.data_type() == &DataType::Binary =>
                {
                    bounds.binary_fields = bounds
                        .binary_fields
                        .checked_add(1)
                        .ok_or(LayoutResourceError::Arithmetic)?;
                    (3, 0, width)
                }
                _ => {
                    let required = if include_binary {
                        "flat fixed-width or standard Binary IPC layout required"
                    } else {
                        "flat fixed-width IPC layout required"
                    };
                    return Err(ReaderStructureFailure::SourceModel(required));
                }
            };
            bounds.buffer_descriptors = bounds
                .buffer_descriptors
                .checked_add(descriptors)
                .ok_or(LayoutResourceError::Arithmetic)?;
            bounds.widest_value_bits = bounds.widest_value_bits.max(bits);
            bounds.logical_bytes_per_row = bounds
                .logical_bytes_per_row
                .checked_add(logical)
                .ok_or(LayoutResourceError::Arithmetic)?;
            self.read_node(
                field,
                ReaderArrayHeaderClass::Retained,
                &mut rows,
                &mut variadic,
                &mut |_| Ok(false),
            )?;
        }
        self.private_headers(bounds.buffer_descriptors, ReaderArrayHeaderClass::Retained)?;
        self.pushes::<ArrayRef>(fields.len(), class)?;
        Ok(bounds)
    }

    fn flat_preflight_tables(&mut self, fields: usize) -> Result<(), ReaderStructureFailure<H>> {
        // The online preflight creates these same two scratch tables.
        let temporary = ReaderArrayHeaderClass::Temporary;
        self.array::<&arrow_schema::Field>(fields, temporary)?;
        self.array::<crate::record_geometry::RecursiveNodeGeometry<'_>>(fields, temporary)
    }

    /// Quote Work for the canonical flat Int64/Utf8View reader from its
    /// frozen schema and wire length. The reader's initial Buffer Vec grows
    /// by reallocating the same backing. Work observes the net resize; only
    /// its largest backing can coexist with the separately allocated tables.
    /// The general record reader still reports every allocation request.
    pub fn flat_int64_utf8_view_record_batch_work_headers(
        &mut self,
        schema: &Schema,
        wire_bytes: usize,
    ) -> Result<FlatUtf8ViewRecordBounds, ReaderStructureFailure<H>> {
        // A verified, inline 16-byte Buffer vector contains the four fixed
        // descriptors and then the variadic buffers. Body extents can alias
        // each other but this metadata vector must still fit in the frame.
        let variadic_buffers =
            (wire_bytes / std::mem::size_of::<arrow_ipc::Buffer>()).saturating_sub(4);
        self.flat_preflight_tables(2)?;
        self.flat_int64_utf8_view_headers(schema, variadic_buffers)?;
        Ok(FlatUtf8ViewRecordBounds {
            variadic_buffers,
            repair_buffer_descriptors: INT64_UTF8_VALUE_REPAIRS.len(),
        })
    }

    /// Bound either remapping or the original reader when it already has at
    /// most one variadic buffer, including the complete metadata preflight.
    pub fn bounded_flat_int64_utf8_view_work_headers(
        &mut self,
        schema: &Schema,
    ) -> Result<(), ReaderStructureFailure<H>> {
        self.flat_preflight_tables(2)?;
        self.remapped_flat_int64_utf8_view_headers(schema)
    }

    /// Price the array construction after the original metadata preflight.
    /// The rebased view vector itself is requested by the codec at its exact
    /// row count. The existing one-buffer reader models a superset of header
    /// allocations, including the temporary table and the backing header.
    pub fn remapped_flat_int64_utf8_view_headers(
        &mut self,
        schema: &Schema,
    ) -> Result<(), ReaderStructureFailure<H>> {
        self.flat_int64_utf8_view_headers(schema, 1)
    }

    fn flat_int64_utf8_view_headers(
        &mut self,
        schema: &Schema,
        variadic_buffers: usize,
    ) -> Result<(), ReaderStructureFailure<H>> {
        let tail = Self::int64_utf8_view_tail(schema)?;
        let temporary = ReaderArrayHeaderClass::Temporary;
        let retained = ReaderArrayHeaderClass::Retained;
        self.array::<i64>(4, temporary)?;
        self.read_node(
            &schema.fields()[0],
            retained,
            &mut None::<std::iter::Empty<i64>>,
            &mut std::iter::empty(),
            &mut |_| Ok(false),
        )?;
        self.read_view_buffers(variadic_buffers, retained, VecGrowthAccounting::LiveBacking)?;
        self.finish_read_node(tail.data_type(), retained)?;
        self.private_headers(INT64_UTF8_VALUE_REPAIRS.len(), retained)?;
        self.pushes::<ArrayRef>(2, temporary)
    }

    fn int64_utf8_view_tail(
        schema: &Schema,
    ) -> Result<&arrow_schema::Field, ReaderStructureFailure<H>> {
        int64_pair_tail(schema)
            .filter(|tail| tail.data_type() == &DataType::Utf8View)
            .ok_or(ReaderStructureFailure::SourceModel(
                "flat Int64 and Utf8View IPC layout required",
            ))
    }

    /// Price both messages of the Int32/Utf8 dictionary representation of the
    /// exact flat Int64/Utf8View recipe. The caller separately prices two body
    /// copies, two record value repairs, and one dictionary offset repair.
    /// Includes the additional allocations of the per-Unit dictionary recipe
    /// and the first insertion in the original decode dictionary table.
    pub fn flat_int64_utf8_dictionary_unit_headers(
        &mut self,
        schema: &Schema,
    ) -> Result<(), ReaderStructureFailure<H>> {
        let tail = Self::int64_utf8_view_tail(schema)?;
        let temporary = ReaderArrayHeaderClass::Temporary;
        let retained = ReaderArrayHeaderClass::Retained;

        // The tag-1 UnitRecipe constructs one replacement field with two
        // boxed DataTypes, then one values-only schema and dictionary slot.
        self.clone_dictionary_type(&DataType::Int32, &DataType::Utf8, retained)?;
        self.array::<u8>(tail.name().len(), retained)?;
        self.shared::<arrow_schema::Field>(retained)?;
        self.array::<crate::DictionarySlot>(1, retained)?;
        self.shared::<arrow_schema::Field>(retained)?;
        self.array::<arrow_schema::FieldRef>(1, retained)?;
        self.layout(
            arc_layout(Layout::new::<arrow_schema::FieldRef>())?,
            retained,
        )?;
        self.shared::<Schema>(retained)?;

        self.flat_preflight_tables(1)?;
        self.flat_preflight_tables(2)?;
        let work = &mut *self.work;
        let bytes = novarocks_type_contract::owned_resources::hashmap::next_insert_allocation_upper_bound_observed::<i64, ArrayRef, ReaderStructureFailure<H>>(
            0, 0, || work().map_err(ReaderStructureFailure::Creator),
        )?;
        (self.opaque)(bytes, temporary).map_err(ReaderStructureFailure::Creator)?;
        self.private_headers(UTF8_DICTIONARY_OFFSET_REPAIR.len(), retained)?;
        self.dictionary_values_headers(&DataType::Utf8)?;

        self.private_headers(INT64_UTF8_VALUE_REPAIRS.len(), retained)?;
        self.read_node(
            &schema.fields()[0],
            retained,
            &mut None::<std::iter::Empty<i64>>,
            &mut std::iter::empty(),
            &mut |_| Ok(false),
        )?;
        self.read_dictionary_node(&DataType::Int32, &DataType::Utf8, true, retained)?;
        self.pushes::<ArrayRef>(2, temporary)
    }

    pub fn record_batch_with_repair_payload(
        &mut self,
        schema: &Schema,
        batch: arrow_ipc::RecordBatch<'_>,
        body: &[u8],
        root_class: ReaderArrayHeaderClass,
        dictionary_present: impl FnMut(i64) -> Result<bool, H>,
    ) -> Result<(), ReaderStructureFailure<H>> {
        self.record_batch_inner(schema, batch, body, root_class, dictionary_present, true)
    }
    fn record_batch_inner(
        &mut self,
        schema: &Schema,
        batch: arrow_ipc::RecordBatch<'_>,
        body: &[u8],
        root_class: ReaderArrayHeaderClass,
        mut dictionary_present: impl FnMut(i64) -> Result<bool, H>,
        repair_payload: bool,
    ) -> Result<(), ReaderStructureFailure<H>> {
        let repair = if !repair_payload {
            BufferRepair::HeadersOnly
        } else if batch.compression().is_none()
            && (Self::int64_utf8_view_tail(schema).is_ok() || is_int64_utf8_dictionary(schema))
        {
            // Arrow 60.2 aligns FixedWidth specs only. Validity and the
            // variadic u8 extents merely alias the original uncompressed body.
            // Geometry validation still checks all descriptors and offsets.
            BufferRepair::Selected(INT64_UTF8_VALUE_REPAIRS)
        } else {
            BufferRepair::All
        };
        self.buffer_branches(batch, body, root_class, repair)?;
        let mut node_rows = repair_payload.then(|| {
            batch
                .nodes()
                .into_iter()
                .flat_map(|nodes| nodes.iter())
                .map(|node| node.length())
        });
        let counts = batch.variadicBufferCounts();
        if let Some(counts) = counts
            && !counts.is_empty()
        {
            self.array::<i64>(counts.len().max(4), ReaderArrayHeaderClass::Temporary)?;
        }
        let mut variadic = counts.into_iter().flat_map(|counts| counts.iter());
        for field in schema.fields() {
            self.read_node(
                field,
                root_class,
                &mut node_rows,
                &mut variadic,
                &mut dictionary_present,
            )?;
        }
        if node_rows.as_mut().is_some_and(|rows| rows.next().is_some()) {
            return Err(ReaderStructureFailure::SourceModel(
                "IPC array header FieldNodes remain",
            ));
        }
        // Original root column Vec belongs to RecordBatch, which materializer
        // consumes and destroys. Nested array-owned tables use Retained above.
        self.pushes::<ArrayRef>(schema.fields().len(), ReaderArrayHeaderClass::Temporary)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_buffer::{OffsetBuffer, ScalarBuffer};
    use arrow_schema::{Field, UnionFields};
    use std::io::Cursor;
    use std::sync::Arc;

    #[test]
    fn dictionary_lookup_borrows_the_first_match_without_requesting_storage() {
        #[expect(
            deprecated,
            reason = "The Arrow IPC fixture uses explicit dictionary IDs"
        )]
        let dictionary = |name, value| {
            Field::new_dict(
                name,
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(value)),
                true,
                7,
                false,
            )
        };
        let root = Field::new_struct(
            "root",
            vec![
                dictionary("first", DataType::Utf8),
                dictionary("later", DataType::LargeUtf8),
            ],
            true,
        );
        let mut steps = 0;
        let value = ReaderArrayStructureObserver {
            request: &mut |_, _| panic!("dictionary lookup does not allocate"),
            opaque: &mut |_, _| panic!("dictionary lookup does not allocate"),
            work: &mut || {
                steps += 1;
                Ok::<_, &'static str>(())
            },
        }
        .dictionary_value_in_field(&root, 7)
        .unwrap();

        assert_eq!(value, Some(&DataType::Utf8));
        assert_eq!(steps, 2);
    }

    fn sources() -> Vec<ArrayRef> {
        let entries = StructArray::try_new(
            vec![
                Field::new("key", DataType::Int32, false),
                Field::new("value", DataType::Utf8, true),
            ]
            .into(),
            vec![
                Arc::new(Int32Array::from(vec![7, 8])),
                Arc::new(StringArray::from(vec![Some("a"), None])),
            ],
            None,
        )
        .unwrap();
        let map = MapArray::try_new(
            Arc::new(Field::new("entries", entries.data_type().clone(), false)),
            OffsetBuffer::new(ScalarBuffer::from(vec![0_i32, 1, 2])),
            entries,
            None,
            false,
        )
        .unwrap();
        let run = RunArray::<Int32Type>::try_new(
            &Int32Array::from(vec![2, 4]),
            &StringArray::from(vec!["first", "second"]),
        )
        .unwrap();
        let fields = UnionFields::try_new(
            vec![4, 9],
            vec![
                Field::new("number", DataType::Int32, false),
                Field::new("text", DataType::Utf8, true),
            ],
        )
        .unwrap();
        let union = UnionArray::try_new(
            fields,
            ScalarBuffer::from(vec![4_i8, 9]),
            Some(ScalarBuffer::from(vec![0_i32, 0])),
            vec![
                Arc::new(Int32Array::from(vec![7])),
                Arc::new(StringArray::from(vec![Some("text")])),
            ],
        )
        .unwrap();
        let views = StringViewArray::from(vec!["an external reader view value", "small"]);
        let nested_views = ListArray::try_new(
            Arc::new(Field::new("item", DataType::Utf8View, true)),
            OffsetBuffer::new(ScalarBuffer::from(vec![0_i32, 1, 2])),
            Arc::new(views.clone()),
            None,
        )
        .unwrap();
        vec![
            Arc::new(map),
            Arc::new(run),
            Arc::new(union),
            Arc::new(views),
            Arc::new(nested_views),
        ]
    }
    fn write(batch: &RecordBatch) -> Vec<u8> {
        let mut bytes = Vec::new();
        let mut writer =
            arrow_ipc::writer::StreamWriter::try_new(&mut bytes, batch.schema().as_ref()).unwrap();
        writer.write(batch).unwrap();
        writer.finish().unwrap();
        drop(writer);
        bytes
    }
    fn record(bytes: &[u8], offset: usize) -> (arrow_ipc::RecordBatch<'_>, &[u8]) {
        // This fixture uses the actual standard continuation produced by the
        // original writer, and the original verified flatbuffer reader.
        assert_eq!(&bytes[offset..offset + 4], &[255; 4]);
        let len = u32::from_le_bytes(bytes[offset + 4..offset + 8].try_into().unwrap()) as usize;
        let message = arrow_ipc::root_as_message(&bytes[offset + 8..offset + 8 + len]).unwrap();
        let body_start = offset + 8 + len;
        (
            message.header_as_record_batch().unwrap(),
            &bytes[body_start..body_start + message.bodyLength() as usize],
        )
    }

    #[test]
    fn flat_fixed_bound_covers_actual_nullable_reader_headers() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("fixed", DataType::Int64, true),
            Field::new("bit", DataType::Boolean, true),
            Field::new("null", DataType::Null, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![Some(3), None])),
                Arc::new(BooleanArray::from(vec![Some(false), None])),
                Arc::new(NullArray::new(2)),
            ],
        )
        .unwrap();
        let bytes = write(&batch);
        let reader =
            arrow_ipc::reader::StreamReader::try_new(Cursor::new(bytes.as_slice()), None).unwrap();
        let (metadata, body) = record(&bytes, reader.get_ref().position() as usize);
        let cost = std::cell::Cell::new(0);
        let mut request = |layout: Layout, _| {
            cost.set(cost.get() + layout.size());
            Ok::<_, ()>(())
        };
        let mut opaque = |bytes, _| {
            cost.set(cost.get() + bytes);
            Ok(())
        };
        let mut observer = ReaderArrayStructureObserver {
            request: &mut request,
            opaque: &mut opaque,
            work: &mut || Ok(()),
        };
        let bound = observer.flat_fixed_record_batch_headers(&schema).unwrap();
        assert_eq!(bound.buffer_descriptors, metadata.buffers().unwrap().len());
        assert_eq!(bound.widest_value_bits, 64);
        assert_eq!(bound.logical_bytes_per_row, 9);
        assert_eq!(bound.binary_fields, 0);
        let upper = cost.replace(0);
        observer
            .record_batch(
                &schema,
                metadata,
                body,
                ReaderArrayHeaderClass::Retained,
                |_| Ok(false),
            )
            .unwrap();
        assert!(upper >= cost.get());
    }

    #[test]
    fn flat_binary_bound_covers_writer_results_reader_requests() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("kind", DataType::Int8, false),
            Field::new("target_ordinal", DataType::Int32, false),
            Field::new("row_count", DataType::Int64, true),
            Field::new("commit_fragment", DataType::Binary, true),
            Field::new("auxiliary_channel_0", DataType::Binary, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int8Array::from(vec![1, 2, 3])),
                Arc::new(Int32Array::from(vec![0; 3])),
                Arc::new(Int64Array::from(vec![Some(3), None, None])),
                Arc::new(BinaryArray::from(vec![
                    None,
                    Some(b"fragment".as_slice()),
                    None,
                ])),
                Arc::new(BinaryArray::from(vec![
                    None,
                    None,
                    Some(b"state".as_slice()),
                ])),
            ],
        )
        .unwrap();
        let bytes = write(&batch);
        let reader =
            arrow_ipc::reader::StreamReader::try_new(Cursor::new(bytes.as_slice()), None).unwrap();
        let (metadata, body) = record(&bytes, reader.get_ref().position() as usize);
        let cost = std::cell::Cell::new(0);
        let mut observer = ReaderArrayStructureObserver {
            request: &mut |layout: Layout, _| {
                cost.set(cost.get() + layout.size());
                Ok::<_, ()>(())
            },
            opaque: &mut |bytes, _| {
                cost.set(cost.get() + bytes);
                Ok(())
            },
            work: &mut || Ok(()),
        };
        assert!(observer.flat_fixed_record_batch_headers(&schema).is_err());
        cost.set(0);
        let bound = observer
            .flat_record_batch_headers_with_binary(&schema)
            .unwrap();
        assert_eq!(bound.buffer_descriptors, 12);
        assert_eq!(bound.buffer_descriptors, metadata.buffers().unwrap().len());
        assert_eq!(bound.widest_value_bits, 64);
        assert_eq!(bound.logical_bytes_per_row, 21);
        assert_eq!(bound.binary_fields, 2);
        let repair_bytes_upper = bound.buffer_descriptors * body.len().max(8).next_multiple_of(64);
        let upper = cost.replace(0) + repair_bytes_upper;
        observer
            .record_batch_with_repair_payload(
                &schema,
                metadata,
                body,
                ReaderArrayHeaderClass::Retained,
                |_| Ok(false),
            )
            .unwrap();
        assert!(upper >= cost.get());
    }

    #[test]
    fn flat_binary_bound_rejects_other_variable_and_dictionary_layouts() {
        let mut observer = ReaderArrayStructureObserver {
            request: &mut |_, _| Ok::<_, ()>(()),
            opaque: &mut |_, _| Ok(()),
            work: &mut || Ok(()),
        };
        for unsupported in [
            DataType::Utf8,
            DataType::LargeBinary,
            DataType::BinaryView,
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Binary)),
        ] {
            let schema = Schema::new(vec![Field::new("value", unsupported, true)]);
            assert!(matches!(
                observer.flat_record_batch_headers_with_binary(&schema),
                Err(ReaderStructureFailure::SourceModel(_))
            ));
        }
    }

    #[test]
    fn flat_view_quote_keeps_overlapping_variadic_extents_out_of_repair_payload() {
        const VARIADIC: usize = 8;
        const VALUE_LEN: usize = 1024;
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Int64, false),
            Field::new("value", DataType::Utf8View, false),
        ]));
        let mut body = vec![b'a'; 128 + VALUE_LEN];
        body[1..9].copy_from_slice(&7_i64.to_le_bytes());
        let view = arrow_data::ByteView::new(VALUE_LEN as u32, b"aaaa")
            .with_buffer_index(VARIADIC as u32 - 1);
        body[64..80].copy_from_slice(&view.as_u128().to_le_bytes());
        let mut builder = flatbuffers::FlatBufferBuilder::new();
        let nodes = builder.create_vector(&[arrow_ipc::FieldNode::new(1, 0); 2]);
        let mut descriptors = vec![
            arrow_ipc::Buffer::new(0, 0),
            arrow_ipc::Buffer::new(1, 8),
            arrow_ipc::Buffer::new(0, 0),
            arrow_ipc::Buffer::new(64, 16),
        ];
        descriptors.extend([arrow_ipc::Buffer::new(128, VALUE_LEN as i64); VARIADIC]);
        let buffers = builder.create_vector(&descriptors);
        let counts = builder.create_vector(&[VARIADIC as i64]);
        let batch = arrow_ipc::RecordBatch::create(
            &mut builder,
            &arrow_ipc::RecordBatchArgs {
                length: 1,
                nodes: Some(nodes),
                buffers: Some(buffers),
                variadicBufferCounts: Some(counts),
                ..Default::default()
            },
        );
        builder.finish(batch, None);
        let metadata =
            flatbuffers::root::<arrow_ipc::RecordBatch>(builder.finished_data()).unwrap();
        let opaque = std::cell::Cell::new(0);
        let structures = std::cell::Cell::new(0);
        let mut observer = ReaderArrayStructureObserver {
            request: &mut |layout: Layout, _| {
                structures.set(structures.get() + layout.size());
                Ok::<_, ()>(())
            },
            opaque: &mut |bytes, _| {
                opaque.set(opaque.get() + bytes);
                Ok(())
            },
            work: &mut || Ok(()),
        };
        // Use the real descriptor vector's byte extent as the lower bound on
        // possible wire length to test maximum-count geometry directly.
        let quote = observer
            .flat_int64_utf8_view_record_batch_work_headers(
                &schema,
                descriptors.len() * std::mem::size_of::<arrow_ipc::Buffer>(),
            )
            .unwrap();
        assert_eq!(quote.variadic_buffers, VARIADIC);
        assert_eq!(quote.repair_buffer_descriptors, 2);
        let header_upper = structures.replace(0);
        let repair_headers = opaque.replace(0);
        observer
            .flat_preflight_tables(schema.fields().len())
            .unwrap();
        let preflight_headers = structures.replace(0);
        observer
            .record_batch_with_repair_payload(
                &schema,
                metadata,
                &body,
                ReaderArrayHeaderClass::Retained,
                |_| Ok(false),
            )
            .unwrap();
        // The temporary ten-buffer Vec grows through capacities 4, 8 and
        // 16. Its superseded capacities are only counted as requests by
        // the full reader observer, never live alongside the last backing.
        let superseded = Layout::array::<Buffer>(4 + 8).unwrap().size();
        assert_eq!(
            header_upper + superseded,
            preflight_headers + structures.get()
        );
        assert_eq!(opaque.get() - repair_headers, 2 * 64);
        let prefix =
            flat_int64_utf8_body_prefix(&schema, metadata, crate::DecodeKind::RecordBatch).unwrap();
        assert_eq!(prefix, INT64_UTF8_RECORD_BODY_ALIGNMENT - 1);
        let mut padded = arrow_buffer::MutableBuffer::with_capacity(body.len() + prefix);
        padded.resize(prefix, 0);
        padded.extend_from_slice(&body);
        let aligned_body = Buffer::from(padded).slice(prefix);
        assert_eq!(aligned_body.as_slice(), body.as_slice());
        let original_key = aligned_body.slice(1).as_ptr();
        let original_view = aligned_body.slice(64).as_ptr();
        let decoded = arrow_ipc::reader::read_record_batch(
            &aligned_body,
            metadata,
            schema,
            &std::collections::HashMap::new(),
            None,
            &arrow_ipc::MetadataVersion::V5,
        )
        .unwrap();
        assert_eq!(
            decoded.column(0).to_data().buffers()[0].as_ptr(),
            original_key
        );
        assert_ne!(
            decoded.column(1).to_data().buffers()[0].as_ptr(),
            original_view
        );
        let value = decoded
            .column(1)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap();
        assert_eq!(value.value(0).len(), VALUE_LEN);
    }

    #[test]
    fn flat_dictionary_quote_covers_the_values_and_record_reader_requests() {
        let integer = Field::new("key", DataType::Int64, false);
        let canonical = Schema::new(vec![
            integer.clone(),
            Field::new("value", DataType::Utf8View, true),
        ]);
        let dictionary = DictionaryArray::<Int32Type>::new(
            Int32Array::from(vec![Some(0), Some(0), None]),
            Arc::new(StringArray::from(vec!["one shared dictionary value"])),
        );
        let physical = Arc::new(Schema::new(vec![
            integer,
            Field::new("value", dictionary.data_type().clone(), true),
        ]));
        let batch = RecordBatch::try_new(
            physical,
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(dictionary),
            ],
        )
        .unwrap();
        let bytes = write(&batch);
        let mut reader =
            arrow_ipc::reader::StreamReader::try_new(Cursor::new(bytes.as_slice()), None).unwrap();
        let offset = reader.get_ref().position() as usize;
        let len = u32::from_le_bytes(bytes[offset + 4..offset + 8].try_into().unwrap()) as usize;
        let body_start = offset + 8 + len;
        let message = arrow_ipc::root_as_message(&bytes[offset + 8..body_start]).unwrap();
        let dictionary = message.header_as_dictionary_batch().unwrap();
        let body_end = body_start + message.bodyLength() as usize;
        let dictionary_body = &bytes[body_start..body_end];
        let (record, record_body) = record(&bytes, body_end);
        let cost = std::cell::Cell::new(0);
        let mut observer = ReaderArrayStructureObserver {
            request: &mut |layout: Layout, _| {
                cost.set(cost.get() + layout.size());
                Ok::<_, ()>(())
            },
            opaque: &mut |bytes, _| {
                cost.set(cost.get() + bytes);
                Ok(())
            },
            work: &mut || Ok(()),
        };
        observer
            .flat_int64_utf8_dictionary_unit_headers(&canonical)
            .unwrap();
        let repair_upper = dictionary_body.len().max(8).next_multiple_of(64)
            + 2 * record_body.len().max(8).next_multiple_of(64);
        let upper = cost.replace(0) + repair_upper;
        let physical = reader.schema();
        observer
            .dictionary_batch_with_repair_payload(
                &physical,
                dictionary.id(),
                dictionary.data().unwrap(),
                dictionary_body,
            )
            .unwrap();
        observer
            .record_batch_with_repair_payload(
                &physical,
                record,
                record_body,
                ReaderArrayHeaderClass::Retained,
                |id| Ok(id == dictionary.id()),
            )
            .unwrap();
        assert!(upper >= cost.get());
        assert_eq!(reader.next().unwrap().unwrap(), batch);
    }

    #[test]
    fn reader_array_headers_preserve_real_map_run_union_and_nested_view_roundtrip() {
        for array in sources() {
            let schema = Arc::new(Schema::new(vec![Field::new(
                "value",
                array.data_type().clone(),
                true,
            )]));
            let batch = RecordBatch::try_new(schema, vec![array]).unwrap();
            let bytes = write(&batch);
            let mut reader =
                arrow_ipc::reader::StreamReader::try_new(Cursor::new(bytes.as_slice()), None)
                    .unwrap();
            let (metadata, body) = record(&bytes, reader.get_ref().position() as usize);
            let mut retained = 0;
            let mut temporary = 0;
            ReaderArrayStructureObserver {
                request: &mut |layout, class| {
                    if layout.size() != 0 {
                        match class {
                            ReaderArrayHeaderClass::Retained => retained += 1,
                            ReaderArrayHeaderClass::Temporary => temporary += 1,
                        }
                    };
                    Ok::<_, ()>(())
                },
                opaque: &mut |_, _| Ok(()),
                work: &mut || Ok(()),
            }
            .record_batch(
                reader.schema().as_ref(),
                metadata,
                body,
                ReaderArrayHeaderClass::Retained,
                |_| Ok(false),
            )
            .unwrap();
            assert!(retained > 0);
            assert!(temporary > 0);
            let decoded = reader.next().unwrap().unwrap();
            assert_eq!(decoded.num_rows(), batch.num_rows());
            assert_eq!(decoded.column(0).data_type(), batch.column(0).data_type());
            assert_eq!(decoded.column(0).to_data(), batch.column(0).to_data());
        }
    }
    #[test]
    fn reader_array_first_creator_refusal_has_no_tail_work_or_second_request() {
        let array = sources().remove(0);
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            array.data_type().clone(),
            true,
        )]));
        let batch = RecordBatch::try_new(schema, vec![array]).unwrap();
        let bytes = write(&batch);
        let mut reader =
            arrow_ipc::reader::StreamReader::try_new(Cursor::new(bytes.as_slice()), None).unwrap();
        let (metadata, body) = record(&bytes, reader.get_ref().position() as usize);
        let refused = std::cell::Cell::new(false);
        let requests = std::cell::Cell::new(0);
        let failure = ReaderArrayStructureObserver {
            request: &mut |_, _| {
                requests.set(requests.get() + 1);
                refused.set(true);
                Err("original creator")
            },
            opaque: &mut |_, _| {
                requests.set(requests.get() + 1);
                refused.set(true);
                Err("original creator")
            },
            work: &mut || {
                assert!(
                    !refused.get(),
                    "tail work must not replace first creator refusal"
                );
                Ok(())
            },
        }
        .record_batch(
            reader.schema().as_ref(),
            metadata,
            body,
            ReaderArrayHeaderClass::Retained,
            |_| Ok(false),
        )
        .unwrap_err();
        assert!(matches!(
            failure,
            ReaderStructureFailure::Creator("original creator")
        ));
        assert_eq!(requests.get(), 1);
        // The model refusal happened before the original decoder operation;
        // no input was consumed, and its source remains valid and unchanged.
        let decoded = reader.next().unwrap().unwrap();
        assert_eq!(decoded.column(0).to_data(), batch.column(0).to_data());
    }
    #[test]
    fn reader_decompression_empty_buffer_uses_original_arrow_constructor_and_first_header_refusal()
    {
        let mut builder = flatbuffers::FlatBufferBuilder::new();
        let nodes = builder.create_vector(&[arrow_ipc::FieldNode::new(0, 0)]);
        let buffers =
            builder.create_vector(&[arrow_ipc::Buffer::new(0, 0), arrow_ipc::Buffer::new(0, 8)]);
        let compression = arrow_ipc::BodyCompression::create(
            &mut builder,
            &arrow_ipc::BodyCompressionArgs {
                codec: arrow_ipc::CompressionType::ZSTD,
                method: arrow_ipc::BodyCompressionMethod::BUFFER,
            },
        );
        let record = arrow_ipc::RecordBatch::create(
            &mut builder,
            &arrow_ipc::RecordBatchArgs {
                length: 0,
                nodes: Some(nodes),
                buffers: Some(buffers),
                compression: Some(compression),
                ..Default::default()
            },
        );
        builder.finish(record, None);
        let metadata =
            flatbuffers::root::<arrow_ipc::RecordBatch>(builder.finished_data()).unwrap();
        let body = [0_u8; 8];
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int32,
            false,
        )]));
        let mut opaque = 0;
        ReaderArrayStructureObserver {
            request: &mut |_, _| Ok::<_, &str>(()),
            opaque: &mut |_, _| {
                opaque += 1;
                Ok(())
            },
            work: &mut || Ok(()),
        }
        .record_batch(
            schema.as_ref(),
            metadata,
            &body,
            ReaderArrayHeaderClass::Retained,
            |_| Ok(false),
        )
        .unwrap();
        assert!(opaque > 0);
        let decoded = arrow_ipc::reader::read_record_batch(
            &Buffer::from(body.to_vec()),
            metadata,
            schema.clone(),
            &std::collections::HashMap::new(),
            None,
            &arrow_ipc::MetadataVersion::V5,
        )
        .unwrap();
        assert_eq!(decoded.num_rows(), 0);
        assert_eq!(decoded.column(0).data_type(), &DataType::Int32);
        let refused = std::cell::Cell::new(false);
        let calls = std::cell::Cell::new(0);
        let error = ReaderArrayStructureObserver {
            request: &mut |_, _| {
                assert!(!refused.get());
                Ok(())
            },
            opaque: &mut |_, _| {
                calls.set(calls.get() + 1);
                refused.set(true);
                Err("original header refusal")
            },
            work: &mut || {
                assert!(!refused.get(), "no tail after original header refusal");
                Ok(())
            },
        }
        .record_batch(
            schema.as_ref(),
            metadata,
            &body,
            ReaderArrayHeaderClass::Retained,
            |_| Ok(false),
        )
        .unwrap_err();
        assert!(matches!(
            error,
            ReaderStructureFailure::Creator("original header refusal")
        ));
        assert_eq!(calls.get(), 1);
    }
    #[test]
    fn reader_misaligned_original_buffer_roundtrip_uses_same_private_header_bound() {
        let mut builder = flatbuffers::FlatBufferBuilder::new();
        let nodes = builder.create_vector(&[arrow_ipc::FieldNode::new(1, 0)]);
        let buffers =
            builder.create_vector(&[arrow_ipc::Buffer::new(0, 0), arrow_ipc::Buffer::new(1, 4)]);
        let record = arrow_ipc::RecordBatch::create(
            &mut builder,
            &arrow_ipc::RecordBatchArgs {
                length: 1,
                nodes: Some(nodes),
                buffers: Some(buffers),
                ..Default::default()
            },
        );
        builder.finish(record, None);
        let metadata =
            flatbuffers::root::<arrow_ipc::RecordBatch>(builder.finished_data()).unwrap();
        let body = [0_u8, 1, 0, 0, 0];
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int32,
            false,
        )]));
        let mut bounds = 0;
        ReaderArrayStructureObserver {
            request: &mut |_, _| Ok::<_, ()>(()),
            opaque: &mut |_, _| {
                bounds += 1;
                Ok(())
            },
            work: &mut || Ok(()),
        }
        .record_batch(
            schema.as_ref(),
            metadata,
            &body,
            ReaderArrayHeaderClass::Retained,
            |_| Ok(false),
        )
        .unwrap();
        assert!(bounds > 0);
        let decoded = arrow_ipc::reader::read_record_batch(
            &Buffer::from(body.to_vec()),
            metadata,
            schema,
            &std::collections::HashMap::new(),
            None,
            &arrow_ipc::MetadataVersion::V5,
        )
        .unwrap();
        assert_eq!(decoded.num_rows(), 1);
        assert_eq!(
            decoded
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .value(0),
            1
        );
    }
    #[test]
    fn online_repair_payloads_count_overlapping_descriptors_and_empty_offsets_before_decode() {
        let mut builder = flatbuffers::FlatBufferBuilder::new();
        let nodes = builder.create_vector(&[arrow_ipc::FieldNode::new(1, 0); 2]);
        let buffers = builder.create_vector(&[
            arrow_ipc::Buffer::new(0, 0),
            arrow_ipc::Buffer::new(1, 4),
            arrow_ipc::Buffer::new(0, 0),
            arrow_ipc::Buffer::new(1, 4),
        ]);
        let record = arrow_ipc::RecordBatch::create(
            &mut builder,
            &arrow_ipc::RecordBatchArgs {
                length: 1,
                nodes: Some(nodes),
                buffers: Some(buffers),
                ..Default::default()
            },
        );
        builder.finish(record, None);
        let metadata =
            flatbuffers::root::<arrow_ipc::RecordBatch>(builder.finished_data()).unwrap();
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, true),
        ]);
        let body = [0, 1, 0, 0, 0];
        let measure = |repair| {
            let mut bytes = 0;
            let mut observer = ReaderArrayStructureObserver {
                request: &mut |_, _| Ok::<_, &'static str>(()),
                opaque: &mut |count, _| {
                    bytes += count;
                    Ok(())
                },
                work: &mut || Ok(()),
            };
            if repair {
                observer.record_batch_with_repair_payload(
                    &schema,
                    metadata,
                    &body,
                    ReaderArrayHeaderClass::Retained,
                    |_| Ok(false),
                )
            } else {
                observer.record_batch(
                    &schema,
                    metadata,
                    &body,
                    ReaderArrayHeaderClass::Retained,
                    |_| Ok(false),
                )
            }
            .unwrap();
            bytes
        };
        assert_eq!(measure(true) - measure(false), 4 * 64);
        let calls = std::cell::Cell::new(0);
        let stopped = std::cell::Cell::new(false);
        let failure = ReaderArrayStructureObserver {
            request: &mut |_, _| {
                assert!(!stopped.get());
                Ok(())
            },
            opaque: &mut |_, _| {
                assert!(!stopped.get());
                calls.set(calls.get() + 1);
                if calls.get() == 2 {
                    stopped.set(true);
                    Err("original repair capacity refusal")
                } else {
                    Ok(())
                }
            },
            work: &mut || {
                assert!(!stopped.get());
                Ok(())
            },
        }
        .record_batch_with_repair_payload(
            &schema,
            metadata,
            &body,
            ReaderArrayHeaderClass::Retained,
            |_| Ok(false),
        )
        .unwrap_err();
        assert!(matches!(
            failure,
            ReaderStructureFailure::Creator("original repair capacity refusal")
        ));
        assert_eq!(
            calls.get(),
            2,
            "no later descriptor work after the original refusal"
        );
    }
    #[test]
    fn reader_validation_nullmask_headers_preserve_masked_fixed_list_and_dictionary_values_nulls() {
        let item = Arc::new(Field::new("item", DataType::Int32, false));
        let list: ArrayRef = Arc::new(
            FixedSizeListArray::try_new(
                item,
                2,
                Arc::new(Int32Array::from(vec![None, None, Some(7), Some(8)])),
                Some(arrow_buffer::NullBuffer::from(vec![false, true])),
            )
            .unwrap(),
        );
        let dictionary: ArrayRef = Arc::new(
            DictionaryArray::<Int32Type>::try_new(
                Int32Array::from(vec![0, 2]),
                Arc::new(StringArray::from(vec![Some("a"), None, Some("b")])),
            )
            .unwrap(),
        );
        let fields = vec![Field::new("dict", dictionary.data_type().clone(), false)].into();
        let nested: ArrayRef =
            Arc::new(StructArray::try_new(fields, vec![dictionary], None).unwrap());
        let run: ArrayRef = Arc::new(
            RunArray::<Int32Type>::try_new(
                &Int32Array::from(vec![2, 4]),
                &Int32Array::from(vec![Some(1), None]),
            )
            .unwrap(),
        );
        let run_fields = vec![Field::new("run", run.data_type().clone(), false)].into();
        let masked_run: ArrayRef = Arc::new(
            StructArray::try_new(
                run_fields,
                vec![run],
                Some(arrow_buffer::NullBuffer::from(vec![
                    true, true, false, false,
                ])),
            )
            .unwrap(),
        );
        let union_fields = UnionFields::try_new(
            vec![1, 2],
            vec![
                Field::new("number", DataType::Int32, false),
                Field::new("unused", DataType::Null, true),
            ],
        )
        .unwrap();
        let union: ArrayRef = Arc::new(
            UnionArray::try_new(
                union_fields,
                ScalarBuffer::from(vec![1_i8, 1]),
                Some(ScalarBuffer::from(vec![0_i32, 1])),
                vec![
                    Arc::new(Int32Array::from(vec![1, 2])),
                    Arc::new(NullArray::new(1)),
                ],
            )
            .unwrap(),
        );
        let required_union_fields =
            vec![Field::new("union", union.data_type().clone(), false)].into();
        let required_union: ArrayRef =
            Arc::new(StructArray::try_new(required_union_fields, vec![union], None).unwrap());
        for array in [list, nested, masked_run, required_union] {
            let schema = Arc::new(Schema::new(vec![Field::new(
                "value",
                array.data_type().clone(),
                true,
            )]));
            let batch = RecordBatch::try_new(schema, vec![array]).unwrap();
            let bytes = write(&batch);
            let mut reader =
                arrow_ipc::reader::StreamReader::try_new(Cursor::new(bytes.as_slice()), None)
                    .unwrap();
            // Dictionary stream has messages before its record; use the
            // original reader to obtain that record's matching source schema.
            let decoded = reader.next().unwrap().unwrap();
            assert_eq!(decoded.column(0).to_data(), batch.column(0).to_data());
            let mut calls = 0;
            let ty = batch.column(0).data_type();
            let mut model = ReaderArrayStructureObserver {
                request: &mut |_, _| Ok::<_, ()>(()),
                opaque: &mut |_, class| {
                    assert_eq!(class, ReaderArrayHeaderClass::Temporary);
                    calls += 1;
                    Ok(())
                },
                work: &mut || Ok(()),
            };
            match ty {
                DataType::FixedSizeList(..) => model.validation_null_headers(ty).unwrap(),
                DataType::Struct(fields) => {
                    model.logical_null_headers(fields[0].data_type()).unwrap()
                }
                _ => unreachable!(),
            }
            assert!(calls > 0);
            // Preserve the required child declarations; NULL is allowed only
            // through the original parent mask or unused dictionary entry.
            match ty {
                DataType::FixedSizeList(field, _) => assert!(!field.is_nullable()),
                DataType::Struct(fields) => assert!(!fields[0].is_nullable()),
                _ => unreachable!(),
            }
        }
    }
    mod bitmap_payload_tests {
        use super::*;
        fn bitmap_model_bounds(
            schema: &Schema,
            rows: i64,
            nodes: &[(i64, i64)],
            buffers: &[(i64, i64)],
            body: &[u8],
            online: bool,
        ) -> Vec<(usize, ReaderArrayHeaderClass)> {
            let mut builder = flatbuffers::FlatBufferBuilder::new();
            let nodes = builder.create_vector(
                &nodes
                    .iter()
                    .map(|(len, nulls)| arrow_ipc::FieldNode::new(*len, *nulls))
                    .collect::<Vec<_>>(),
            );
            let buffers = builder.create_vector(
                &buffers
                    .iter()
                    .map(|(offset, len)| arrow_ipc::Buffer::new(*offset, *len))
                    .collect::<Vec<_>>(),
            );
            let record = arrow_ipc::RecordBatch::create(
                &mut builder,
                &arrow_ipc::RecordBatchArgs {
                    length: rows,
                    nodes: Some(nodes),
                    buffers: Some(buffers),
                    ..Default::default()
                },
            );
            builder.finish(record, None);
            let record =
                flatbuffers::root::<arrow_ipc::RecordBatch>(builder.finished_data()).unwrap();
            let mut bounds = Vec::new();
            let mut model = ReaderArrayStructureObserver {
                request: &mut |_, _| Ok::<_, ()>(()),
                opaque: &mut |bytes, class| {
                    bounds.push((bytes, class));
                    Ok(())
                },
                work: &mut || Ok(()),
            };
            if online {
                model
                    .record_batch_with_repair_payload(
                        schema,
                        record,
                        body,
                        ReaderArrayHeaderClass::Retained,
                        |_| Ok(true),
                    )
                    .unwrap();
            } else {
                model
                    .record_batch(
                        schema,
                        record,
                        body,
                        ReaderArrayHeaderClass::Retained,
                        |_| Ok(true),
                    )
                    .unwrap();
            }
            bounds
        }

        #[test]
        fn online_logical_bitmap_is_scoped_to_the_required_child_not_an_unrelated_nullable_subtree()
        {
            let nullable_list = DataType::List(Arc::new(Field::new("item", DataType::Null, true)));
            let root = DataType::Struct(
                vec![
                    Arc::new(Field::new("key", DataType::Null, false)),
                    Arc::new(Field::new("unused", nullable_list, true)),
                ]
                .into(),
            );
            let schema = Schema::new(vec![Field::new("value", root, true)]);
            let buffers = [(0, 0), (0, 0), (0, 8)];
            let small = [(1, 0), (1, 1), (1, 0), (1, 1)];
            let large = [(1, 0), (1, 1), (1, 0), (1 << 20, 1 << 20)];
            let a = bitmap_model_bounds(&schema, 1, &small, &buffers, &[0; 8], true);
            let b = bitmap_model_bounds(&schema, 1, &large, &buffers, &[0; 8], true);
            assert_eq!(
                a, b,
                "unreachable nullable descendants do not authorize another child's huge bitmap"
            );
            assert!(!b.iter().any(|(bytes, _)| *bytes >= (1 << 20) / 8));
            // The preserved constant/header-only author must not even inspect the rows.
            assert_eq!(
                bitmap_model_bounds(&schema, 1, &small, &buffers, &[0; 8], false),
                bitmap_model_bounds(&schema, 1, &large, &buffers, &[0; 8], false),
            );
        }

        #[test]
        fn online_empty_dictionary_union_reserves_its_one_bit_constants() {
            let dictionary =
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
            let fields =
                UnionFields::try_new(vec![0], vec![Field::new("encoded", dictionary, true)])
                    .unwrap();
            let union = DataType::Union(fields.clone(), arrow_schema::UnionMode::Dense);
            let root =
                DataType::Struct(vec![Arc::new(Field::new("required", union, false))].into());
            let schema = Schema::new(vec![Field::new("value", root, true)]);
            let bounds = bitmap_model_bounds(
                &schema,
                0,
                &[(0, 0), (0, 0), (0, 0)],
                &[(0, 0); 5],
                &[],
                true,
            );
            assert!(
                bounds.contains(&(4 * 64, ReaderArrayHeaderClass::Temporary)),
                "dictionary child fact64 + dense Union constants/result fact3*64"
            );
            // This is the actual Arrow branch, independent of the model's byte count:
            // installed nullable dictionary values return Some(empty logical nulls),
            // and the dense Union gathers with one-null + one-valid constants.
            let keys: ArrayRef = Arc::new(
                DictionaryArray::<Int32Type>::try_new(
                    Int32Array::from(Vec::<i32>::new()),
                    Arc::new(StringArray::from(vec![Some("x"), None])),
                )
                .unwrap(),
            );
            assert_eq!(keys.logical_nulls().unwrap().len(), 0);
            let union = UnionArray::try_new(
                fields,
                Vec::<i8>::new().into(),
                Some(Vec::<i32>::new().into()),
                vec![keys],
            )
            .unwrap();
            assert_eq!(union.logical_nulls().unwrap().len(), 0);
        }

        #[test]
        fn online_run_value_fact_and_sparse_union_growth_use_their_own_row_geometry() {
            let run = DataType::RunEndEncoded(
                Arc::new(Field::new("run_ends", DataType::Int32, false)),
                Arc::new(Field::new("values", DataType::Null, true)),
            );
            let root = DataType::Struct(vec![Arc::new(Field::new("required", run, false))].into());
            let schema = Schema::new(vec![Field::new("value", root, true)]);
            let bounds = bitmap_model_bounds(
                &schema,
                1025,
                &[(1025, 0), (1025, 0), (2, 0), (2, 2)],
                &[(0, 0), (0, 0), (0, 8)],
                &[0; 8],
                true,
            );
            assert!(
                bounds.contains(&(64 + 192, ReaderArrayHeaderClass::Temporary)),
                "values fact is 2 bits/64 bytes; the expanded run output is 1025 bits/192 bytes"
            );
            let fields = UnionFields::try_new(
                vec![0, 1],
                vec![
                    Field::new("number", DataType::Int32, true),
                    Field::new("unused", DataType::Null, true),
                ],
            )
            .unwrap();
            let union = DataType::Union(fields, arrow_schema::UnionMode::Sparse);
            let root =
                DataType::Struct(vec![Arc::new(Field::new("required", union, false))].into());
            let schema = Schema::new(vec![Field::new("value", root, true)]);
            let bounds = bitmap_model_bounds(
                &schema,
                1025,
                &[(1025, 0), (1025, 0), (1025, 0), (1025, 1025)],
                &[(0, 0), (0, 1025), (0, 0), (0, 4100)],
                &vec![0; 4100],
                true,
            );
            assert!(bounds.contains(&(192 + 3 * 192, ReaderArrayHeaderClass::Temporary)));
            // Pinned sparse helper initially collects floor(n/64) u64s, then pushes
            // one remainder. MutableBuffer can grow128->256; cumulative384 <=3*192.
        }
    }
}
