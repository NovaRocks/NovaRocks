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

use std::{cell::Cell, ops::Range};

use arrow_array::ArrayRef;
use novarocks_scalar_types::{CompileCheckpoints, ValueKind, ValueLogicalType};
use novarocks_value_arrays::{
    ByteLayout,
    access::{BoundByteSource, ByteRegion as Backing},
    build::{RowWriter, ValueBuilder, WriteFailure, check_single_output_extent},
};

use crate::{
    FunctionValueType, KernelFailure, RowDataError, ScalarCallInput,
    aggregate_scalar::{checked_binary_output_offset, checked_utf8_output_offset},
    kernel_control::invalid,
    selected_copy::{ByteViewOutputCharge, byte_view_write_failure},
};

use super::{
    BorrowedBytes, BorrowedText, Bytes, RowFailure, RowInputs, RowOutput, RowResult, RowWork, Text,
    TextPreflight, private,
    runtime::{
        Arguments, InputStorage, Inputs, Located, Output, RowCall, next_argument, validate_input,
    },
    values::scratch,
};

#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum Domain {
    Text,
    Binary,
    Variant,
    HyperLogLog,
    QDigestBigint,
    QDigestReal,
    QDigestDouble,
    TDigest,
    SetDigest,
    Json,
    JsonPath,
}

fn byte_layout(ty: &FunctionValueType, domain: Domain) -> Option<ByteLayout> {
    layout_for_binding(ty.typed_binding().borrowed(), domain)
}

pub(super) fn layout_for_binding(
    ty: novarocks_scalar_types::BorrowedTypedValueBinding<'_>,
    domain: Domain,
) -> Option<ByteLayout> {
    let layout = ByteLayout::from_data_type(ty.data_type())?;
    let valid = match ty.value_type().kind() {
        ValueKind::String | ValueKind::BoundedCharacter(_) => {
            domain == Domain::Text && layout.is_utf8()
        }
        ValueKind::Binary => domain == Domain::Binary && !layout.is_utf8(),
        ValueKind::Nominal(ValueLogicalType::JsonPath) => {
            domain == Domain::JsonPath && layout == ByteLayout::LargeBinary
        }
        ValueKind::Nominal(ValueLogicalType::Json) => {
            domain == Domain::Json && layout == ByteLayout::LargeBinary
        }
        ValueKind::Nominal(ValueLogicalType::HyperLogLog) => {
            domain == Domain::HyperLogLog && layout == ByteLayout::Binary
        }
        ValueKind::Nominal(ValueLogicalType::QDigestBigint) => {
            domain == Domain::QDigestBigint && layout == ByteLayout::Binary
        }
        ValueKind::Nominal(ValueLogicalType::QDigestReal) => {
            domain == Domain::QDigestReal && layout == ByteLayout::Binary
        }
        ValueKind::Nominal(ValueLogicalType::QDigestDouble) => {
            domain == Domain::QDigestDouble && layout == ByteLayout::Binary
        }
        ValueKind::Nominal(ValueLogicalType::SetDigest) => {
            domain == Domain::SetDigest && layout == ByteLayout::Binary
        }
        ValueKind::Nominal(ValueLogicalType::TDigest) => {
            domain == Domain::TDigest && layout == ByteLayout::Binary
        }
        ValueKind::Nominal(ValueLogicalType::Variant) => {
            domain == Domain::Variant && layout == ByteLayout::LargeBinary
        }
        _ => false,
    };
    valid.then_some(layout)
}

fn bind_bytes<'batch>(
    args: &mut Arguments<'batch>,
    domain: Domain,
) -> Result<Located<'batch, BoundByteSource<'batch>>, KernelFailure> {
    let (arg, ty) = next_argument(args)?;
    let layout = byte_layout(ty, domain)
        .ok_or_else(|| invalid("byte reader differs from its selected value type"))?;
    let reader = BoundByteSource::bind(arg.array(), layout).map_err(KernelFailure::from_domain)?;
    Ok(Located { arg, reader })
}

impl Inputs for Text {
    type Bound<'batch> = Located<'batch, BoundByteSource<'batch>>;

    fn validate(
        types: &mut dyn Iterator<Item = &FunctionValueType>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<InputStorage, KernelFailure> {
        validate_input(types, work, |ty| byte_layout(ty, Domain::Text).is_some())
    }

    fn bind<'batch>(
        args: &mut Arguments<'batch>,
        work: &RowWork<'_>,
    ) -> Result<Self::Bound<'batch>, KernelFailure> {
        work.charge(1)?;
        bind_bytes(args, Domain::Text)
    }

    fn read<'batch, 'row, 'control: 'row>(
        bound: &'row Self::Bound<'batch>,
        ordinal: usize,
        row: usize,
        work: &'row RowWork<'control>,
    ) -> Result<<Self as RowInputs>::Values<'batch, 'row, 'control>, KernelFailure> {
        TextValue::get(bound.reader, bound.at(ordinal, row), work)
    }
}

impl Inputs for BorrowedText {
    type Bound<'batch> = Located<'batch, BoundByteSource<'batch>>;

    fn validate(
        types: &mut dyn Iterator<Item = &FunctionValueType>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<InputStorage, KernelFailure> {
        <Text as Inputs>::validate(types, work)
    }

    fn bind<'batch>(
        args: &mut Arguments<'batch>,
        work: &RowWork<'_>,
    ) -> Result<Self::Bound<'batch>, KernelFailure> {
        work.charge(1)?;
        bind_bytes(args, Domain::Text)
    }

    fn read<'batch, 'row, 'control: 'row>(
        bound: &'row Self::Bound<'batch>,
        ordinal: usize,
        row: usize,
        work: &'row RowWork<'control>,
    ) -> Result<<Self as RowInputs>::Values<'batch, 'row, 'control>, KernelFailure> {
        work.charge(1)?;
        let text = bound
            .reader
            .text(bound.at(ordinal, row))
            .map_err(KernelFailure::from_domain)?;
        work.charge(text.map_or(0, str::len))?;
        Ok(text)
    }
}

impl Inputs for Bytes {
    const BYTE_INPUT: bool = true;
    type Bound<'batch> = Located<'batch, BoundByteSource<'batch>>;

    fn validate(
        types: &mut dyn Iterator<Item = &FunctionValueType>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<InputStorage, KernelFailure> {
        validate_input(types, work, |ty| byte_layout(ty, Domain::Binary).is_some())
    }

    fn bind<'batch>(
        args: &mut Arguments<'batch>,
        work: &RowWork<'_>,
    ) -> Result<Self::Bound<'batch>, KernelFailure> {
        work.charge(1)?;
        bind_bytes(args, Domain::Binary)
    }

    fn read<'batch, 'row, 'control: 'row>(
        bound: &'row Self::Bound<'batch>,
        ordinal: usize,
        row: usize,
        work: &'row RowWork<'control>,
    ) -> Result<<Self as RowInputs>::Values<'batch, 'row, 'control>, KernelFailure> {
        ByteValue::get(bound.reader, bound.at(ordinal, row), work)
    }
}

impl Inputs for BorrowedBytes {
    type Bound<'batch> = Located<'batch, BoundByteSource<'batch>>;

    fn validate(
        types: &mut dyn Iterator<Item = &FunctionValueType>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<InputStorage, KernelFailure> {
        <Bytes as Inputs>::validate(types, work)
    }

    fn bind<'batch>(
        args: &mut Arguments<'batch>,
        work: &RowWork<'_>,
    ) -> Result<Self::Bound<'batch>, KernelFailure> {
        work.charge(1)?;
        bind_bytes(args, Domain::Binary)
    }

    fn read<'batch, 'row, 'control: 'row>(
        bound: &'row Self::Bound<'batch>,
        ordinal: usize,
        row: usize,
        work: &'row RowWork<'control>,
    ) -> Result<<Self as RowInputs>::Values<'batch, 'row, 'control>, KernelFailure> {
        work.charge(1)?;
        let value = bound
            .reader
            .value(bound.at(ordinal, row))
            .map_err(KernelFailure::from_domain)?;
        work.charge(value.map_or(0, <[u8]>::len))?;
        Ok(value)
    }
}

// Nominal binary domains borrow a complete payload, but each has
// its own exact input validation and selected output type.
macro_rules! nominal_bytes {
    ($marker:ident, $writer:ident) => {
        pub struct $marker;
        pub struct $writer<'row, 'control>(ValueWriter<'row, 'control>);
        impl $writer<'_, '_> {
            pub fn append(&mut self, segment: &[u8]) -> Result<(), KernelFailure> {
                self.0.write(segment.len(), |row, grow, work| {
                    row.write_bytes(segment, grow, work)
                })
            }
        }
        impl private::Inputs for $marker {}
        impl RowInputs for $marker {
            type Values<'batch, 'work, 'control: 'work> = Option<&'batch [u8]>;
        }
        impl private::Output for $marker {}
        impl RowOutput for $marker {
            type Value = ();
            type Writer<'row, 'control: 'row> = $writer<'row, 'control>;
        }

        impl Inputs for $marker {
            type Bound<'batch> = Located<'batch, BoundByteSource<'batch>>;

            fn validate(
                types: &mut dyn Iterator<Item = &FunctionValueType>,
                work: &mut CompileCheckpoints<'_>,
            ) -> Result<InputStorage, KernelFailure> {
                validate_input(types, work, |ty| byte_layout(ty, Domain::$marker).is_some())
            }

            fn bind<'batch>(
                args: &mut Arguments<'batch>,
                work: &RowWork<'_>,
            ) -> Result<Self::Bound<'batch>, KernelFailure> {
                work.charge(1)?;
                bind_bytes(args, Domain::$marker)
            }

            fn read<'batch, 'row, 'control: 'row>(
                bound: &'row Self::Bound<'batch>,
                ordinal: usize,
                row: usize,
                work: &'row RowWork<'control>,
            ) -> Result<<Self as RowInputs>::Values<'batch, 'row, 'control>, KernelFailure> {
                work.charge(1)?;
                let value = bound
                    .reader
                    .value(bound.at(ordinal, row))
                    .map_err(KernelFailure::from_domain)?;
                work.charge(value.map_or(0, <[u8]>::len))?;
                Ok(value)
            }
        }
    };
}
nominal_bytes!(Variant, VariantWriter);
nominal_bytes!(HyperLogLog, HyperLogLogWriter);
nominal_bytes!(QDigestBigint, QDigestBigintWriter);
nominal_bytes!(QDigestReal, QDigestRealWriter);
nominal_bytes!(QDigestDouble, QDigestDoubleWriter);
nominal_bytes!(TDigest, TDigestWriter);
nominal_bytes!(SetDigest, SetDigestWriter);

pub struct TextValue<'batch, 'work, 'control> {
    text: &'batch str,
    metered: Cell<bool>,
    source: BoundByteSource<'batch>,
    row: usize,
    work: &'work RowWork<'control>,
}

pub struct ByteValue<'batch, 'work, 'control> {
    bytes: &'batch [u8],
    metered: Cell<bool>,
    source: BoundByteSource<'batch>,
    row: usize,
    work: &'work RowWork<'control>,
}

pub struct TextRegion<'batch> {
    slice: &'batch str,
    backing: Option<Backing<'batch>>,
}

pub struct ByteRegion<'batch> {
    slice: &'batch [u8],
    backing: Option<Backing<'batch>>,
}

fn region_backing(
    source: BoundByteSource<'_>,
    row: usize,
    range: Range<usize>,
) -> Result<Option<Backing<'_>>, KernelFailure> {
    Ok(source
        .backing_region(row)
        .map_err(KernelFailure::from_domain)?
        .map(|backing| Backing {
            buffer: backing.buffer,
            offset: backing.offset + range.start,
            len: range.len(),
        }))
}

impl<'batch, 'work, 'control> TextValue<'batch, 'work, 'control> {
    pub(super) fn get(
        source: BoundByteSource<'batch>,
        row: usize,
        work: &'work RowWork<'control>,
    ) -> Result<Option<Self>, KernelFailure> {
        work.charge(1)?;
        Ok(source
            .text(row)
            .map_err(KernelFailure::from_domain)?
            .map(|text| Self {
                metered: Cell::new(false),
                text,
                source,
                row,
                work,
            }))
    }

    pub fn borrowed(&self) -> Result<&'batch str, KernelFailure> {
        self.as_str()
    }

    /// Reading the bound cell already accounted for its offset or view descriptor.
    pub fn byte_len(&self) -> usize {
        self.text.len()
    }

    /// Meter the whole value once. Searches may reuse the borrowed text;
    /// report any additional algorithm work through the original RowWork.
    pub fn as_str(&self) -> Result<&'batch str, KernelFailure> {
        self.work.charge(if self.metered.get() {
            0
        } else {
            self.text.len()
        })?;
        self.metered.set(true);
        Ok(self.text)
    }

    pub fn char_indices(
        &self,
    ) -> impl DoubleEndedIterator<Item = Result<(usize, char), KernelFailure>> {
        Metered::new(self.text.char_indices(), self.work)
    }

    pub fn chars(&self) -> impl DoubleEndedIterator<Item = Result<char, KernelFailure>> {
        Metered::new(self.text.chars(), self.work)
    }

    pub fn region(&self, range: Range<usize>) -> Result<TextRegion<'batch>, KernelFailure> {
        self.work.charge(1)?;
        let slice = self
            .text
            .get(range.clone())
            .ok_or_else(|| invalid("borrowed text region must end on UTF-8 boundaries"))?;
        Ok(TextRegion {
            slice,
            backing: region_backing(self.source, self.row, range)?,
        })
    }

    pub fn with_opaque<R>(&self, f: impl FnOnce(&'batch str) -> R) -> Result<R, KernelFailure> {
        self.work.opaque(|| f(self.text))
    }
}

impl<'batch, 'work, 'control> ByteValue<'batch, 'work, 'control> {
    pub(super) fn get(
        source: BoundByteSource<'batch>,
        row: usize,
        work: &'work RowWork<'control>,
    ) -> Result<Option<Self>, KernelFailure> {
        work.charge(1)?;
        Ok(source
            .value(row)
            .map_err(KernelFailure::from_domain)?
            .map(|bytes| Self {
                metered: Cell::new(false),
                bytes,
                source,
                row,
                work,
            }))
    }

    pub fn borrowed(&self) -> Result<&'batch [u8], KernelFailure> {
        self.as_bytes()
    }

    /// Constant time even for a large external view.
    pub fn byte_len(&self) -> usize {
        self.bytes.len()
    }

    /// Meter the whole input once, retaining the original slice for chunked work.
    pub fn as_bytes(&self) -> Result<&'batch [u8], KernelFailure> {
        self.work.charge(if self.metered.get() {
            0
        } else {
            self.bytes.len()
        })?;
        self.metered.set(true);
        Ok(self.bytes)
    }

    pub fn bytes(&self) -> impl DoubleEndedIterator<Item = Result<u8, KernelFailure>> {
        Metered::new(self.bytes.iter().copied(), self.work)
    }

    pub fn region(&self, range: Range<usize>) -> Result<ByteRegion<'batch>, KernelFailure> {
        self.work.charge(1)?;
        let slice = self
            .bytes
            .get(range.clone())
            .ok_or_else(|| invalid("borrowed byte region exceeds the selected input value"))?;
        Ok(ByteRegion {
            slice,
            backing: region_backing(self.source, self.row, range)?,
        })
    }

    pub fn with_opaque<R>(&self, f: impl FnOnce(&'batch [u8]) -> R) -> Result<R, KernelFailure> {
        self.work.opaque(|| f(self.bytes))
    }
}

struct Metered<'work, 'control, I> {
    iter: I,
    work: &'work RowWork<'control>,
    refused: bool,
}

impl<'work, 'control, I: Iterator> Metered<'work, 'control, I> {
    fn new(iter: I, work: &'work RowWork<'control>) -> Self {
        Self {
            iter,
            work,
            refused: false,
        }
    }

    fn advance(
        &mut self,
        read: impl FnOnce(&mut I) -> Option<I::Item>,
    ) -> Option<Result<I::Item, KernelFailure>> {
        if self.refused || self.iter.size_hint().1 == Some(0) {
            return None;
        }
        if let Err(error) = self.work.charge(1) {
            self.refused = true;
            return Some(Err(error));
        }
        read(&mut self.iter).map(Ok)
    }
}

impl<I: Iterator> Iterator for Metered<'_, '_, I> {
    type Item = Result<I::Item, KernelFailure>;

    fn next(&mut self) -> Option<Self::Item> {
        self.advance(Iterator::next)
    }
}

impl<I: DoubleEndedIterator> DoubleEndedIterator for Metered<'_, '_, I> {
    fn next_back(&mut self) -> Option<Self::Item> {
        self.advance(DoubleEndedIterator::next_back)
    }
}

/// Only successful measured rows have a payload. Errors stay in the sole
/// selected error journal, so writing neither repeats nor reorders them.
pub(super) struct PayloadPlan {
    pub(super) rows: Option<Vec<Option<usize>>>,
    pub(super) skipped: Vec<usize>,
    layout: ByteLayout,
    count: usize,
    pub(super) total: usize,
    _charge: ByteViewOutputCharge,
}

impl PayloadPlan {
    pub(super) fn new(
        layout: ByteLayout,
        count: usize,
        mode: TextPreflight,
        work: &RowWork<'_>,
    ) -> Result<Self, KernelFailure> {
        let charge = ByteViewOutputCharge::new(work.host)?;
        Ok(Self {
            layout,
            count,
            skipped: Vec::new(),
            rows: if mode == TextPreflight::Batch {
                Some(scratch(count, &charge, work)?)
            } else {
                None
            },
            total: 0,
            _charge: charge,
        })
    }

    pub(super) fn push(
        &mut self,
        ordinal: usize,
        extent: Option<usize>,
        strict_null: bool,
    ) -> Result<(), KernelFailure> {
        if let Some(bytes) = extent {
            check_single_output_extent(self.layout, self.total as u128, bytes as u128)
                .map_err(KernelFailure::from_domain)?;
            self.total = self
                .total
                .checked_add(bytes)
                .ok_or(KernelFailure::ResourceExhausted)?;
        } else if self.rows.is_none() && !strict_null {
            if self.skipped.len() == self.skipped.capacity() {
                let extra = self
                    .skipped
                    .capacity()
                    .max(1)
                    .min(self.count - self.skipped.len());
                self._charge.grow(
                    std::alloc::Layout::array::<usize>(extra)
                        .map_err(|_| KernelFailure::ResourceExhausted)?,
                )?;
                self.skipped
                    .try_reserve_exact(extra)
                    .map_err(|_| KernelFailure::ResourceExhausted)?;
            }
            self.skipped.push(ordinal);
        }
        if let Some(rows) = &mut self.rows {
            rows.push(extent);
        }
        Ok(())
    }
    pub(super) fn validate(&self) -> Result<(), KernelFailure> {
        ValueBuilder::<allocator_api2::alloc::Global>::planned_layouts(
            self.layout,
            self.count,
            self.total,
            0,
        )
        .map_err(KernelFailure::from_domain)?;
        Ok(())
    }
}

pub struct TextWriter<'row, 'control>(ValueWriter<'row, 'control>);
pub struct ByteWriter<'row, 'control>(ValueWriter<'row, 'control>);
pub struct JsonWriter<'row, 'control>(ValueWriter<'row, 'control>);

pub struct JsonPathWriter<'row, 'control>(ValueWriter<'row, 'control>);
impl private::Output for super::JsonPath {}
impl RowOutput for super::JsonPath {
    type Value = ();
    type Writer<'row, 'control: 'row> = JsonPathWriter<'row, 'control>;
}
impl JsonPathWriter<'_, '_> {
    pub fn append(&mut self, path: crate::legacy_json_path::Path<'_>) -> Result<(), KernelFailure> {
        let text = path.text();
        self.0.write(text.len(), |row, grow, work| {
            row.write_bytes(text.as_bytes(), grow, work)
        })
    }
}
impl private::Output for super::Json {}
impl RowOutput for super::Json {
    type Value = ();
    type Writer<'row, 'control: 'row> = JsonWriter<'row, 'control>;
}

impl JsonWriter<'_, '_> {
    /// Publish a complete SQL JSON frame after the operation's validation.
    pub fn append(&mut self, frame: &[u8]) -> Result<(), KernelFailure> {
        if self.0.written != 0 {
            return Err(invalid("JSON output requires a single complete frame"));
        }
        crate::json_value::Node::from_root(frame).map_err(KernelFailure::from_domain)?;
        self.0.write(frame.len(), |row, grow, work| {
            row.write_bytes(frame, grow, work)
        })
    }
}

struct ValueWriter<'row, 'control> {
    row: RowWriter<'row>,
    layout: ByteLayout,
    offset: usize,
    nested: bool,
    expected: Option<usize>,
    measured: bool,
    written: usize,
    charge: &'row ByteViewOutputCharge,
    work: &'row RowWork<'control>,
}

fn observe(work: &RowWork<'_>, units: usize) -> Result<(), KernelFailure> {
    if units == 0 {
        work.checkpoints.borrow_mut().flush()
    } else {
        work.charge(units)
    }
}

// An unfinished value is one unit, even when the author sends fragments.
// Keep the committed prefix separate from the row's preflight cursor.
pub(super) fn check_child_append(
    layout: ByteLayout,
    base: usize,
    written: usize,
) -> Result<usize, KernelFailure> {
    // Nested children report the scalar offset layout alongside List and Map.
    let checked = match layout {
        ByteLayout::Utf8 => checked_utf8_output_offset,
        ByteLayout::Binary => checked_binary_output_offset,
        _ => return check_column_append(layout, base, written),
    };
    let current = i32::try_from(base).map_err(|_| invalid("invalid committed child offset"))?;
    Ok(checked(current, written)? as usize)
}

fn check_column_append(
    layout: ByteLayout,
    base: usize,
    written: usize,
) -> Result<usize, KernelFailure> {
    check_single_output_extent(layout, base as u128, written as u128)
        .map_err(KernelFailure::from_domain)?;
    if layout.is_view() {
        Ok(base)
    } else {
        base.checked_add(written)
            .ok_or(KernelFailure::ResourceExhausted)
    }
}

impl ValueWriter<'_, '_> {
    fn checked_offset(&self, written: usize) -> Result<usize, KernelFailure> {
        if self.nested {
            check_child_append(self.layout, self.offset, written)
        } else {
            check_column_append(self.layout, self.offset, written)
        }
        .map_err(|error| self.work.checkpoints.borrow_mut().refuse(error))
    }

    fn write(
        &mut self,
        bytes: usize,
        f: impl FnOnce(
            &mut RowWriter<'_>,
            &mut dyn FnMut(std::alloc::Layout) -> Result<(), KernelFailure>,
            &mut dyn FnMut(usize) -> Result<(), KernelFailure>,
        ) -> Result<(), WriteFailure<KernelFailure>>,
    ) -> Result<(), KernelFailure> {
        self.work.charge(0)?;
        let written = self
            .written
            .checked_add(bytes)
            .ok_or(KernelFailure::ResourceExhausted)?;
        if self.expected.is_some_and(|expected| written > expected) {
            return Err(self
                .work
                .checkpoints
                .borrow_mut()
                .refuse(invalid("row writer exceeded its measured payload")));
        }
        // An unfinished row can still return a data error. Only a successful
        // row consumes space in the committed prefix.
        self.check_extent(written as u128)?;
        self.written = written;
        // ValueBuilder checks cumulative capacity even for draft fragments.
        // Once the draft cannot be committed, keep measuring the value without
        // reserving more payload. A later row error can still discard it.
        if !self.layout.is_view()
            && self.offset as u64 > self.layout.extent_limit() - written as u64
        {
            return self.work.charge(bytes);
        }
        f(
            &mut self.row,
            &mut |layout| self.charge.grow(layout),
            &mut |n| observe(self.work, n),
        )
        .map_err(|error| {
            self.work
                .checkpoints
                .borrow_mut()
                .refuse(byte_view_write_failure(error))
        })
    }
}

impl ValueWriter<'_, '_> {
    fn check_extent(&self, bytes: u128) -> Result<(), KernelFailure> {
        check_single_output_extent(self.layout, 0, bytes).map_err(|error| {
            self.work
                .checkpoints
                .borrow_mut()
                .refuse(KernelFailure::from_domain(error))
        })
    }

    fn preflight(&mut self, additional: usize) -> Result<(), KernelFailure> {
        if self.measured || self.written != 0 || self.expected.is_none() {
            return Err(invalid("byte extent must precede a row-preflight write"));
        }
        self.work.charge(0)?;
        let bytes = self.expected.unwrap() as u128 + additional as u128;
        self.check_extent(bytes)?;
        self.expected = Some(usize::try_from(bytes).map_err(|_| KernelFailure::ResourceExhausted)?);
        Ok(())
    }
}

macro_rules! byte_preflight {
    ($writer:ident) => {
        impl $writer<'_, '_> {
            pub fn is_view(&self) -> bool {
                self.0.layout.is_view()
            }
            pub fn check_lower_bound(&self, bytes: usize) -> Result<(), KernelFailure> {
                self.0.work.charge(0)?;
                self.0.checked_offset(bytes).map(|_| ())
            }
            pub fn preflight(&mut self, additional: usize) -> Result<(), KernelFailure> {
                self.0.preflight(additional)
            }
        }
    };
}
byte_preflight!(TextWriter);
byte_preflight!(ByteWriter);

impl TextWriter<'_, '_> {
    /// Check the complete offset after all fallible row semantics have succeeded.
    pub fn finish_preflight(&self) -> Result<(), KernelFailure> {
        self.0.work.charge(0)?;
        let bytes = self
            .0
            .expected
            .filter(|_| !self.0.measured && self.0.written == 0)
            .ok_or_else(|| invalid("text extent requires an unwritten row measurement"))?;
        self.0.checked_offset(bytes).map(|_| ())
    }

    pub fn append(&mut self, value: &str) -> Result<(), KernelFailure> {
        self.0.write(value.len(), |row, grow, work| {
            row.write_str(value, grow, work)
        })
    }

    pub fn append_char(&mut self, value: char) -> Result<(), KernelFailure> {
        self.append(value.encode_utf8(&mut [0; 4]))
    }

    pub fn borrow(&mut self, value: TextRegion<'_>) -> Result<(), KernelFailure> {
        match value.backing {
            Some(backing) => self.0.write(value.slice.len(), |row, grow, work| {
                row.write_string_region(
                    backing.buffer,
                    backing.offset..backing.offset + backing.len,
                    value.slice,
                    grow,
                    work,
                )
            }),
            None => self.append(value.slice),
        }
    }
}

impl ByteWriter<'_, '_> {
    pub fn append(&mut self, value: &[u8]) -> Result<(), KernelFailure> {
        self.0.write(value.len(), |row, grow, work| {
            row.write_bytes(value, grow, work)
        })
    }

    pub fn append_byte(&mut self, value: u8) -> Result<(), KernelFailure> {
        self.append(&[value])
    }

    pub fn borrow(&mut self, value: ByteRegion<'_>) -> Result<(), KernelFailure> {
        match value.backing {
            Some(backing) => self.0.write(value.slice.len(), |row, grow, work| {
                row.write_binary_region(
                    backing.buffer,
                    backing.offset..backing.offset + backing.len,
                    grow,
                    work,
                )
            }),
            None => self.append(value.slice),
        }
    }
}

pub struct ByteBuffer {
    values: ValueBuilder,
    offset: usize,
    mark: usize,
    charge: ByteViewOutputCharge,
    planned: Option<usize>,
}

impl ByteBuffer {
    fn start(
        ty: &FunctionValueType,
        domain: Domain,
        rows: usize,
        payload: Option<usize>,
        work: &RowWork<'_>,
    ) -> Result<Self, KernelFailure> {
        let layout = byte_layout(ty, domain)
            .ok_or_else(|| invalid("byte writer has a foreign result layout"))?;
        let charge = ByteViewOutputCharge::new(work.host)?;
        let mut values = ValueBuilder::new(layout).single_output();
        if let Some(payload) = payload {
            values
                .reserve_planned_observed(
                    rows,
                    payload,
                    0,
                    &mut |layout| charge.grow(layout),
                    &mut |units| observe(work, units),
                )
                .map_err(|error| byte_view_write_failure(WriteFailure::Failure(error)))?;
        }
        Ok(Self {
            values,
            offset: 0,
            planned: payload,
            mark: 0,
            charge,
        })
    }

    pub(super) fn nested(layout: ByteLayout, work: &RowWork<'_>) -> Result<Self, KernelFailure> {
        Ok(Self {
            values: ValueBuilder::new(layout).single_output(),
            charge: ByteViewOutputCharge::new(work.host)?,
            offset: 0,
            planned: None,
            mark: 0,
        })
    }

    pub(super) fn begin(&mut self) -> Result<(), KernelFailure> {
        self.mark = self.offset;
        self.values
            .begin_group()
            .map_err(KernelFailure::from_domain)
    }

    pub(super) fn commit(&mut self) -> Result<(), KernelFailure> {
        self.values
            .commit_group()
            .map_err(KernelFailure::from_domain)
    }

    pub(super) fn rollback(&mut self, work: &RowWork<'_>) -> Result<(), KernelFailure> {
        self.offset = self.mark;
        self.values
            .rollback_group_observed(&mut |n| observe(work, n))
            .map_err(|error| byte_view_write_failure(WriteFailure::Failure(error)))
    }

    fn child<'a, 'c>(
        &'a mut self,
        work: &'a RowWork<'c>,
        write: impl FnOnce(ValueWriter<'a, 'c>) -> Result<ValueWriter<'a, 'c>, RowFailure>,
    ) -> Result<(), RowFailure> {
        let value = ValueWriter {
            layout: self.values.layout(),
            offset: self.offset,
            nested: true,
            expected: None,
            measured: false,
            written: 0,
            row: self.values.begin_row(),
            charge: &self.charge,
            work,
        };
        let writer = write(value)?;
        work.charge(0)?;
        self.offset = writer.checked_offset(writer.written)?;
        writer
            .row
            .commit(&mut |layout| writer.charge.grow(layout), &mut |n| {
                observe(work, n)
            })
            .map_err(byte_view_write_failure)?;
        Ok(())
    }

    pub(super) fn copy(
        &mut self,
        source: BoundByteSource<'_>,
        array: &ArrayRef,
        row: usize,
        work: &RowWork<'_>,
    ) -> Result<(), RowFailure> {
        let missing = || invalid("non-null byte source has no physical value");
        let len = source
            .value(row)
            .map_err(KernelFailure::from_domain)?
            .ok_or_else(missing)?
            .len();
        self.child(work, |mut value| {
            value.write(len, |writer, grow, observe| {
                writer.write_array_value(array.as_ref(), row, grow, observe)
            })?;
            Ok(value)
        })
    }

    pub(super) fn null(&mut self, work: &RowWork<'_>) -> Result<(), KernelFailure> {
        self.values
            .append_null(&mut |layout| self.charge.grow(layout), &mut |n| {
                observe(work, n)
            })
            .map_err(byte_view_write_failure)
    }

    pub(super) fn finish(self, work: &RowWork<'_>) -> Result<ArrayRef, KernelFailure> {
        work.charge(0)?;
        if self.planned.is_some_and(|total| total != self.offset) {
            return Err(invalid("byte writer changed the measured total"));
        }
        self.charge
            .finish(self.values, &mut work.checkpoints.borrow_mut())
    }
}

/// A transactional text child column for ordered evaluation. The parent
/// appends its list offset only after the group has committed.
pub struct NestedTextBuffer(ByteBuffer);

fn with_row_work<T>(
    checkpoints: &mut crate::EvaluationCheckpoints<'_>,
    apply: impl FnOnce(&RowWork<'_>) -> Result<T, KernelFailure>,
) -> Result<T, KernelFailure> {
    // Temporarily lend the original clock, including its pending work and
    // first refusal. The byte buffer already owns its allocation authority.
    let placeholder = crate::EvaluationCheckpoints::new(checkpoints.control());
    let work = RowWork {
        checkpoints: std::cell::RefCell::new(std::mem::replace(checkpoints, placeholder)),
        host: None,
        operations: None,
        pattern: None,
    };
    let result = apply(&work);
    *checkpoints = work.checkpoints.into_inner();
    result
}

impl NestedTextBuffer {
    pub fn new(
        layout: ByteLayout,
        host: &std::sync::Arc<dyn crate::AggregateStateAllocator>,
        control: &dyn crate::KernelEvaluationControl,
    ) -> Result<Self, KernelFailure> {
        if !matches!(layout, ByteLayout::Utf8 | ByteLayout::Utf8View) {
            return Err(invalid("expected a text child layout"));
        }
        let work = RowWork {
            checkpoints: std::cell::RefCell::new(crate::EvaluationCheckpoints::new(control)),
            host: Some(host),
            operations: None,
            pattern: None,
        };
        ByteBuffer::nested(layout, &work).map(Self)
    }

    pub fn end_offset(&self) -> Result<i32, KernelFailure> {
        i32::try_from(self.0.values.len()).map_err(|_| KernelFailure::ResourceExhausted)
    }

    pub fn begin(&mut self) -> Result<(), KernelFailure> {
        self.0.begin()
    }
    pub fn commit(&mut self) -> Result<(), KernelFailure> {
        self.0.commit()
    }
    pub fn rollback(
        &mut self,
        checkpoints: &mut crate::EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        with_row_work(checkpoints, |work| self.0.rollback(work))
    }

    pub fn append(
        &mut self,
        value: Option<&str>,
        checkpoints: &mut crate::EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        with_row_work(checkpoints, |work| match value {
            Some(value) => self.write(work, |writer| writer.append(value)),
            None => self.0.null(work),
        })
    }

    fn write(
        &mut self,
        work: &RowWork<'_>,
        write: impl FnOnce(&mut TextWriter<'_, '_>) -> Result<(), KernelFailure>,
    ) -> Result<(), KernelFailure> {
        self.0
            .text(work, |writer| Ok(write(writer)?))
            .map_err(|failure| match failure {
                RowFailure::Call(error) => error,
                RowFailure::Data(_) => {
                    invalid("writing a checked text region cannot raise a row error")
                }
            })
    }

    pub fn borrow(
        &mut self,
        cell: crate::RegexpText<'_>,
        range: Range<usize>,
        checkpoints: &mut crate::EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        with_row_work(checkpoints, |work| {
            let text = TextValue::get(cell.values, cell.row, work)?
                .ok_or_else(|| invalid("selected text cell is null"))?;
            let region = text.region(range)?;
            self.write(work, |writer| writer.borrow(region))
        })
    }

    pub fn finish(
        self,
        checkpoints: &mut crate::EvaluationCheckpoints<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        with_row_work(checkpoints, |work| self.0.finish(work))
    }
}

macro_rules! child_writer {
    ($name:ident,$writer:ident) => {
        impl ByteBuffer {
            pub(super) fn $name(
                &mut self,
                work: &RowWork<'_>,
                write: impl FnOnce(&mut $writer<'_, '_>) -> Result<(), RowFailure>,
            ) -> Result<(), RowFailure> {
                self.child(work, |value| {
                    let mut writer = $writer(value);
                    write(&mut writer)?;
                    Ok(writer.0)
                })
            }
        }
    };
}
child_writer!(text, TextWriter);
child_writer!(bytes, ByteWriter);
child_writer!(variant, VariantWriter);

fn complete(
    writer: ValueWriter<'_, '_>,
    result: Result<RowResult<()>, RowFailure>,
    ordinal: usize,
    committed: &mut usize,
) -> Result<(bool, Option<RowDataError>), KernelFailure> {
    writer.work.charge(0)?;
    if writer.measured && matches!(result, Ok(RowResult::Null) | Err(RowFailure::Data(_))) {
        return Err(invalid(
            "successful text measurement changed during writing",
        ));
    }
    match result {
        Ok(RowResult::Value(())) => {
            if writer.expected.is_some_and(|bytes| writer.written != bytes) {
                return Err(invalid("text writer did not consume its measured payload"));
            }
            *committed = writer.checked_offset(writer.written)?;
            writer
                .row
                .commit(&mut |layout| writer.charge.grow(layout), &mut |n| {
                    observe(writer.work, n)
                })
                .map_err(byte_view_write_failure)?;
            Ok((false, None))
        }
        Ok(RowResult::Null) => {
            writer.row.abort();
            Ok((true, None))
        }
        Err(RowFailure::Data(cause)) => {
            writer.row.abort();
            Ok((true, Some(cause.into_selected_ordinal(ordinal))))
        }
        Err(RowFailure::Call(cause)) => Err(cause),
    }
}

macro_rules! byte_output {
    ($marker:ty, $writer:ident, $domain:ident) => {
        impl Output for $marker {
            type Buffer = ByteBuffer;
            const REQUIRES_HOST: bool = matches!(Domain::$domain, Domain::Variant | Domain::Json);
            const BYTE_OUTPUT: bool = matches!(Domain::$domain, Domain::Text | Domain::Binary);

            fn validate(ty: &FunctionValueType) -> Result<(), KernelFailure> {
                byte_layout(ty, Domain::$domain)
                    .ok_or_else(|| invalid("byte writer differs from its exact selected result"))
                    .map(|_| ())
            }

            fn start(
                ty: &FunctionValueType,
                rows: usize,
                payload: Option<usize>,
                work: &RowWork<'_>,
            ) -> Result<Self::Buffer, KernelFailure> {
                ByteBuffer::start(ty, Domain::$domain, rows, payload, work)
            }

            fn null(output: &mut Self::Buffer, work: &RowWork<'_>) -> Result<(), KernelFailure> {
                output.null(work)
            }

            fn write_row<'control>(
                output: &mut Self::Buffer,
                ordinal: usize,
                work: &RowWork<'control>,
                run: impl RowCall<Self>,
            ) -> Result<Option<RowDataError>, KernelFailure> {
                let (null, error) = {
                    let mut writer = $writer(ValueWriter {
                        layout: output.values.layout(),
                        offset: output.offset,
                        nested: false,
                        expected: run
                            .measured()
                            .or_else(|| (run.preflight() == TextPreflight::Row).then_some(0)),
                        measured: run.measured().is_some()
                            || (run.preflight() == TextPreflight::Total
                                && !output.values.layout().is_view()),
                        written: 0,
                        row: output.values.begin_row(),
                        charge: &output.charge,
                        work,
                    });
                    let result = run.invoke(work, &mut writer);
                    let $writer(transaction) = writer;
                    if matches!(Domain::$domain, Domain::Json | Domain::JsonPath)
                        && matches!(result, Ok(RowResult::Value(())))
                        && transaction.written == 0
                    {
                        return Err(invalid("JSON or path output is missing its value"));
                    }
                    complete(transaction, result, ordinal, &mut output.offset)?
                };
                if null {
                    output.null(work)?;
                }
                Ok(error)
            }

            fn finish(
                output: Self::Buffer,
                _: ScalarCallInput<'_, '_>,
                work: &RowWork<'_>,
            ) -> Result<ArrayRef, KernelFailure> {
                output.finish(work)
            }
        }
    };
}

byte_output!(Text, TextWriter, Text);
byte_output!(Bytes, ByteWriter, Binary);
byte_output!(Variant, VariantWriter, Variant);
byte_output!(HyperLogLog, HyperLogLogWriter, HyperLogLog);
byte_output!(QDigestBigint, QDigestBigintWriter, QDigestBigint);
byte_output!(QDigestReal, QDigestRealWriter, QDigestReal);
byte_output!(QDigestDouble, QDigestDoubleWriter, QDigestDouble);
byte_output!(TDigest, TDigestWriter, TDigest);
byte_output!(SetDigest, SetDigestWriter, SetDigest);
byte_output!(super::Json, JsonWriter, Json);
byte_output!(super::JsonPath, JsonPathWriter, JsonPath);

#[cfg(test)]
mod tests {
    // A real near-full committed prefix would require gigabytes. Exercise the
    // private transaction cursor at the same offset without allocating it.
    use super::*;
    use novarocks_failure_types::{FailureProjection, RepresentationBoundary};

    struct Control;
    impl crate::KernelEvaluationControl for Control {
        fn checkpoint(&self, _: u32) -> Result<(), KernelFailure> {
            Ok(())
        }
        fn wait(&self, _: std::time::Duration) -> Result<(), KernelFailure> {
            unreachable!()
        }
    }

    #[test]
    fn all_byte_layouts_distinguish_value_and_committed_prefix() {
        use ByteLayout::*;
        for layout in [Utf8, Binary, Utf8View, BinaryView, LargeBinary, LargeUtf8] {
            let limit = layout.extent_limit();
            check_column_append(layout, 0, limit as usize).unwrap();
            let failure = check_column_append(layout, 0, limit as usize + 1).unwrap_err();
            let facts = failure.failure_fact().representation().unwrap();
            assert_eq!(facts.boundary, RepresentationBoundary::MinimumUnit);
            assert_eq!(facts.required, Some(limit + 1));
            assert_eq!(facts.extent_limit, Some(limit));
            check_column_append(layout, limit as usize - 1, 1).unwrap();
            let result = check_column_append(layout, limit as usize - 1, 2);
            if layout.is_view() {
                result.unwrap();
            } else {
                let facts = result.unwrap_err().failure_fact().representation().unwrap();
                assert_eq!(facts.boundary, RepresentationBoundary::SingleOutput);
                assert_eq!(facts.required, Some(limit + 1));
                assert_eq!(facts.extent_limit, Some(limit));
            }
        }
    }

    #[test]
    fn row_error_after_two_fragments_precedes_cumulative_offset_failure() {
        for (fail, measured) in [(true, false), (false, false), (false, true)] {
            // A representation refusal is terminal for its invocation.
            let work = RowWork {
                operations: None,
                host: None,
                pattern: None,
                checkpoints: std::cell::RefCell::new(crate::EvaluationCheckpoints::new(&Control)),
            };
            let mut buffer = ByteBuffer::nested(ByteLayout::Utf8, &work).unwrap();
            buffer.offset = i32::MAX as usize - 1;
            let result = {
                let mut writer = TextWriter(ValueWriter {
                    layout: ByteLayout::Utf8,
                    nested: false,
                    offset: buffer.offset,
                    expected: Some(0),
                    measured: false,
                    written: 0,
                    row: buffer.values.begin_row(),
                    charge: &buffer.charge,
                    work: &work,
                });
                writer.preflight(1).unwrap();
                writer.preflight(1).unwrap();
                if measured {
                    let failure = writer.finish_preflight().unwrap_err();
                    let facts = failure.failure_fact().representation().unwrap();
                    assert_eq!(facts.boundary, RepresentationBoundary::SingleOutput);
                    assert_eq!(facts.required, Some(i32::MAX as u64 + 1));
                    assert_eq!(writer.0.written, 0);
                    assert_eq!(
                        work.charge(0).unwrap_err().failure_fact(),
                        failure.failure_fact()
                    );
                    continue;
                }
                writer.append("A").unwrap();
                writer.append("B").unwrap();
                let result = if fail {
                    Err(RowFailure::Data(RowDataError::new(0, "invalid format")))
                } else {
                    Ok(RowResult::Value(()))
                };
                complete(writer.0, result, 1, &mut buffer.offset)
            };
            if fail {
                let (null, error) = result.unwrap();
                assert!(null);
                assert_eq!(error.unwrap().message(), "invalid format");
            } else {
                let detail = result.unwrap_err().failure_fact().representation().unwrap();
                assert_eq!(detail.boundary, RepresentationBoundary::SingleOutput);
                assert_eq!(
                    work.charge(0).unwrap_err().failure_fact().representation(),
                    Some(detail)
                );
            }
            assert_eq!(buffer.offset, i32::MAX as usize - 1);
            assert!(buffer.values.is_empty());
        }
    }
}
