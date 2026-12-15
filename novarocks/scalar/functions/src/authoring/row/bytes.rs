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

use std::ops::Range;

use arrow_array::{Array, ArrayRef, LargeStringArray, StringArray, StringViewArray};
use novarocks_scalar_types::{CompileCheckpoints, ValueKind, ValueLogicalType};
use novarocks_value_arrays::{
    ByteLayout,
    access::{ByteRegion as Backing, ByteSource},
    build::{RowWriter, ValueBuilder, WriteFailure, check_value_extent},
};

use crate::{
    FunctionValueType, KernelFailure, RowDataError, ScalarCallInput,
    aggregate_scalar::{checked_binary_output_offset, checked_utf8_output_offset},
    kernel_control::{internal, invalid},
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
    Json,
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
        ValueKind::Nominal(ValueLogicalType::Json) => {
            domain == Domain::Json && layout == ByteLayout::LargeBinary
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
) -> Result<Located<'batch, ByteSource<'batch>>, KernelFailure> {
    let (arg, ty) = next_argument(args)?;
    let layout = byte_layout(ty, domain)
        .ok_or_else(|| invalid("byte reader differs from its selected value type"))?;
    let reader =
        ByteSource::parse(arg.array(), layout, None).map_err(KernelFailure::from_domain)?;
    Ok(Located { arg, reader })
}

pub enum TextCarrier<'a> {
    Utf8(&'a StringArray),
    Large(&'a LargeStringArray),
    View(&'a StringViewArray),
}

impl<'a> TextCarrier<'a> {
    pub(super) fn bind(array: &'a dyn Array) -> Result<Self, KernelFailure> {
        let any = array.as_any();
        if let Some(values) = any.downcast_ref::<StringArray>() {
            Ok(Self::Utf8(values))
        } else if let Some(values) = any.downcast_ref::<LargeStringArray>() {
            Ok(Self::Large(values))
        } else if let Some(values) = any.downcast_ref::<StringViewArray>() {
            Ok(Self::View(values))
        } else {
            Err(internal("text reader received a foreign selected carrier"))
        }
    }

    pub(super) fn row(&self, row: usize) -> Option<&'a str> {
        match self {
            Self::Utf8(values) => values.is_valid(row).then(|| values.value(row)),
            Self::Large(values) => values.is_valid(row).then(|| values.value(row)),
            Self::View(values) => values.is_valid(row).then(|| values.value(row)),
        }
    }
}

pub struct TextReader<'a> {
    values: TextCarrier<'a>,
    pub(super) source: ByteSource<'a>,
}

impl<'a> TextReader<'a> {
    pub(super) fn new(source: ByteSource<'a>) -> Result<Self, KernelFailure> {
        Ok(Self {
            values: TextCarrier::bind(source.values().as_ref())?,
            source,
        })
    }

    pub(super) fn get<'row, 'control>(
        &self,
        row: usize,
        work: &'row RowWork<'control>,
    ) -> Result<Option<TextValue<'a, 'row, 'control>>, KernelFailure> {
        let mapped = self
            .source
            .mapped_row(row)
            .map_err(KernelFailure::from_domain)?;
        Ok(mapped
            .and_then(|index| self.values.row(index))
            .map(|text| TextValue {
                text,
                source: self.source,
                row,
                work,
            }))
    }
}

fn bind_text<'batch>(
    args: &mut Arguments<'batch>,
) -> Result<Located<'batch, TextReader<'batch>>, KernelFailure> {
    let bound = bind_bytes(args, Domain::Text)?;
    Ok(Located {
        arg: bound.arg,
        reader: TextReader::new(bound.reader)?,
    })
}

impl Inputs for Text {
    type Bound<'batch> = Located<'batch, TextReader<'batch>>;

    fn validate(
        types: &mut dyn Iterator<Item = &FunctionValueType>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<InputStorage, KernelFailure> {
        validate_input(types, work, |ty| byte_layout(ty, Domain::Text).is_some())
    }

    fn bind<'batch>(
        args: &mut Arguments<'batch>,
        _: &RowWork<'_>,
    ) -> Result<Self::Bound<'batch>, KernelFailure> {
        bind_text(args)
    }

    fn read<'batch, 'row, 'control: 'row>(
        bound: &'row Self::Bound<'batch>,
        ordinal: usize,
        row: usize,
        work: &'row RowWork<'control>,
    ) -> Result<<Self as RowInputs>::Values<'batch, 'row, 'control>, KernelFailure> {
        bound.reader.get(bound.at(ordinal, row), work)
    }
}

impl Inputs for BorrowedText {
    type Bound<'batch> = Located<'batch, TextReader<'batch>>;

    fn validate(
        types: &mut dyn Iterator<Item = &FunctionValueType>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<InputStorage, KernelFailure> {
        <Text as Inputs>::validate(types, work)
    }

    fn bind<'batch>(
        args: &mut Arguments<'batch>,
        _: &RowWork<'_>,
    ) -> Result<Self::Bound<'batch>, KernelFailure> {
        bind_text(args)
    }

    fn read<'batch, 'row, 'control: 'row>(
        bound: &'row Self::Bound<'batch>,
        ordinal: usize,
        row: usize,
        work: &'row RowWork<'control>,
    ) -> Result<<Self as RowInputs>::Values<'batch, 'row, 'control>, KernelFailure> {
        let text = bound
            .reader
            .get(bound.at(ordinal, row), work)?
            .map(|value| value.text);
        work.charge(text.map_or(0, str::len))?;
        Ok(text)
    }
}

impl Inputs for Bytes {
    type Bound<'batch> = Located<'batch, ByteSource<'batch>>;

    fn validate(
        types: &mut dyn Iterator<Item = &FunctionValueType>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<InputStorage, KernelFailure> {
        validate_input(types, work, |ty| byte_layout(ty, Domain::Binary).is_some())
    }

    fn bind<'batch>(
        args: &mut Arguments<'batch>,
        _: &RowWork<'_>,
    ) -> Result<Self::Bound<'batch>, KernelFailure> {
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
    type Bound<'batch> = Located<'batch, ByteSource<'batch>>;

    fn validate(
        types: &mut dyn Iterator<Item = &FunctionValueType>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<InputStorage, KernelFailure> {
        <Bytes as Inputs>::validate(types, work)
    }

    fn bind<'batch>(
        args: &mut Arguments<'batch>,
        _: &RowWork<'_>,
    ) -> Result<Self::Bound<'batch>, KernelFailure> {
        bind_bytes(args, Domain::Binary)
    }

    fn read<'batch, 'row, 'control: 'row>(
        bound: &'row Self::Bound<'batch>,
        ordinal: usize,
        row: usize,
        work: &'row RowWork<'control>,
    ) -> Result<<Self as RowInputs>::Values<'batch, 'row, 'control>, KernelFailure> {
        let value = bound
            .reader
            .value(bound.at(ordinal, row))
            .map_err(KernelFailure::from_domain)?;
        work.charge(value.map_or(0, <[u8]>::len))?;
        Ok(value)
    }
}

/// A serialized VARIANT is a complete envelope, distinct from plain binary.
pub struct Variant;
impl private::Inputs for Variant {}
impl RowInputs for Variant {
    type Values<'batch, 'work, 'control: 'work> = Option<&'batch [u8]>;
}
impl private::Output for Variant {}
impl RowOutput for Variant {
    type Value = ();
    type Writer<'row, 'control: 'row> = VariantWriter<'row, 'control>;
}

impl Inputs for Variant {
    type Bound<'batch> = Located<'batch, ByteSource<'batch>>;

    fn validate(
        types: &mut dyn Iterator<Item = &FunctionValueType>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<InputStorage, KernelFailure> {
        validate_input(types, work, |ty| byte_layout(ty, Domain::Variant).is_some())
    }

    fn bind<'batch>(
        args: &mut Arguments<'batch>,
        _: &RowWork<'_>,
    ) -> Result<Self::Bound<'batch>, KernelFailure> {
        bind_bytes(args, Domain::Variant)
    }

    fn read<'batch, 'row, 'control: 'row>(
        bound: &'row Self::Bound<'batch>,
        ordinal: usize,
        row: usize,
        work: &'row RowWork<'control>,
    ) -> Result<<Self as RowInputs>::Values<'batch, 'row, 'control>, KernelFailure> {
        let value = bound
            .reader
            .value(bound.at(ordinal, row))
            .map_err(KernelFailure::from_domain)?;
        work.charge(value.map_or(0, <[u8]>::len))?;
        Ok(value)
    }
}

pub struct TextValue<'batch, 'work, 'control> {
    text: &'batch str,
    source: ByteSource<'batch>,
    row: usize,
    work: &'work RowWork<'control>,
}

pub struct ByteValue<'batch, 'work, 'control> {
    bytes: &'batch [u8],
    source: ByteSource<'batch>,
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
    source: ByteSource<'_>,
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
    pub fn borrowed(&self) -> Result<&'batch str, KernelFailure> {
        self.work.charge(self.text.len())?;
        Ok(self.text)
    }

    pub fn chars(&self) -> impl DoubleEndedIterator<Item = Result<char, KernelFailure>> {
        Metered::new(self.text.chars(), self.work)
    }

    pub fn region(&self, range: Range<usize>) -> Result<TextRegion<'batch>, KernelFailure> {
        self.work.charge(0)?;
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
        source: ByteSource<'batch>,
        row: usize,
        work: &'work RowWork<'control>,
    ) -> Result<Option<Self>, KernelFailure> {
        let value = source.value(row).map_err(KernelFailure::from_domain)?;
        Ok(value.map(|bytes| Self {
            bytes,
            source,
            row,
            work,
        }))
    }

    pub fn borrowed(&self) -> Result<&'batch [u8], KernelFailure> {
        self.work.charge(self.bytes.len())?;
        Ok(self.bytes)
    }

    pub fn bytes(&self) -> impl DoubleEndedIterator<Item = Result<u8, KernelFailure>> {
        Metered::new(self.bytes.iter().copied(), self.work)
    }

    pub fn region(&self, range: Range<usize>) -> Result<ByteRegion<'batch>, KernelFailure> {
        self.work.charge(0)?;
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
    pub(super) rows: Vec<Option<usize>>,
    pub(super) total: usize,
    _charge: ByteViewOutputCharge,
}

impl PayloadPlan {
    pub(super) fn new(count: usize, work: &RowWork<'_>) -> Result<Self, KernelFailure> {
        let charge = ByteViewOutputCharge::new(work.host)?;
        Ok(Self {
            rows: scratch(count, &charge, work)?,
            total: 0,
            _charge: charge,
        })
    }

    pub(super) fn push(&mut self, extent: Option<usize>) -> Result<(), KernelFailure> {
        if let Some(bytes) = extent {
            self.total =
                check_append(ByteLayout::Utf8, self.total as u64, bytes, self.rows.len())? as usize;
        }
        self.rows.push(extent);
        Ok(())
    }

    pub(super) fn validate(&self) -> Result<(), KernelFailure> {
        ValueBuilder::<allocator_api2::alloc::Global>::planned_layouts(
            ByteLayout::Utf8,
            self.rows.len(),
            self.total,
            0,
        )
        .map_err(KernelFailure::from_domain)?;
        Ok(())
    }
}

pub struct TextWriter<'row, 'control>(ValueWriter<'row, 'control>);
pub struct ByteWriter<'row, 'control>(ValueWriter<'row, 'control>);
pub struct VariantWriter<'row, 'control>(ValueWriter<'row, 'control>);
pub struct JsonWriter<'row, 'control>(ValueWriter<'row, 'control>);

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
    committed_rows: usize,
    base: u64,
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
pub(super) fn check_append(
    layout: ByteLayout,
    base: u64,
    written: usize,
    rows: usize,
) -> Result<u64, KernelFailure> {
    // Preserve the original offset diagnostics for regular Utf8 and Binary.
    if matches!(layout, ByteLayout::Utf8 | ByteLayout::Binary) {
        let prefix = i32::try_from(base).map_err(|_| invalid("invalid committed byte prefix"))?;
        let next = if layout == ByteLayout::Utf8 {
            checked_utf8_output_offset(prefix, written)?
        } else {
            checked_binary_output_offset(prefix, written)?
        };
        return Ok(next as u64);
    }
    match check_value_extent(layout, base, written as u64, rows) {
        Ok(()) if layout.is_view() => Ok(base),
        Ok(()) => Ok(base + written as u64),
        Err(WriteFailure::Full) => Err(KernelFailure::from_domain(
            novarocks_value_arrays::ValueError::Representation(layout.representation(
                novarocks_failure_types::RepresentationBoundary::SingleOutput,
                base.checked_add(written as u64),
                Some(layout.extent_limit()),
                None,
            )),
        )),
        Err(error) => Err(byte_view_write_failure(error)),
    }
}

impl ValueWriter<'_, '_> {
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
        check_append(self.layout, 0, written, self.committed_rows)
            .map_err(|error| self.work.checkpoints.borrow_mut().refuse(error))?;
        self.written = written;
        // ValueBuilder checks cumulative capacity even for draft fragments.
        // Once the draft cannot be committed, keep measuring the value without
        // reserving more payload. A later row error can still discard it.
        if !self.layout.is_view() && self.base > self.layout.extent_limit() - written as u64 {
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

impl TextWriter<'_, '_> {
    pub fn is_view(&self) -> bool {
        self.0.layout.is_view()
    }

    /// Refuse an impossible view before computing its exact length.
    pub fn check_lower_bound(&self, bytes: usize) -> Result<(), KernelFailure> {
        let writer = &self.0;
        writer.work.charge(0)?;
        check_value_extent(writer.layout, 0, bytes as u64, writer.committed_rows).map_err(|error| {
            writer
                .work
                .checkpoints
                .borrow_mut()
                .refuse(byte_view_write_failure(error))
        })
    }

    /// Add an exact fragment length before emitting any part of this row.
    /// Each fragment contributes to this value only, independent of prior rows.
    pub fn preflight(&mut self, additional: usize) -> Result<(), KernelFailure> {
        let writer = &mut self.0;
        writer.work.charge(0)?;
        if writer.measured || writer.written != 0 || writer.expected.is_none() {
            return Err(invalid("text extent must precede a row-preflight write"));
        }
        let bytes = writer
            .expected
            .unwrap()
            .checked_add(additional)
            .ok_or(KernelFailure::ResourceExhausted)?;
        check_append(writer.layout, 0, bytes, writer.committed_rows)
            .map_err(|error| writer.work.checkpoints.borrow_mut().refuse(error))?;
        writer.expected = Some(bytes);
        Ok(())
    }

    /// After all semantic checks, reject a fully measured row before emitting
    /// its payload. Unfinished rows must still be able to report a data error.
    pub fn finish_preflight(&self) -> Result<(), KernelFailure> {
        let writer = &self.0;
        writer.work.charge(0)?;
        let Some(bytes) = writer
            .expected
            .filter(|_| !writer.measured && writer.written == 0)
        else {
            return Err(invalid("text extent requires an unwritten row measurement"));
        };
        check_append(writer.layout, writer.base, bytes, writer.committed_rows)
            .map(|_| ())
            .map_err(|error| writer.work.checkpoints.borrow_mut().refuse(error))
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

impl VariantWriter<'_, '_> {
    pub fn append(&mut self, segment: &[u8]) -> Result<(), KernelFailure> {
        self.0.write(segment.len(), |row, grow, work| {
            row.write_bytes(segment, grow, work)
        })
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
    offset: u64,
    mark: u64,
    charge: ByteViewOutputCharge,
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
            mark: 0,
            charge,
        })
    }

    pub(super) fn nested(layout: ByteLayout, work: &RowWork<'_>) -> Result<Self, KernelFailure> {
        Ok(Self {
            values: ValueBuilder::new(layout).single_output(),
            charge: ByteViewOutputCharge::new(work.host)?,
            offset: 0,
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
            committed_rows: self.values.len(),
            base: self.offset,
            expected: None,
            measured: false,
            written: 0,
            row: self.values.begin_row(),
            charge: &self.charge,
            work,
        };
        let writer = write(value)?;
        work.charge(0)?;
        self.offset = check_append(
            writer.layout,
            writer.base,
            writer.written,
            writer.committed_rows,
        )?;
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
        source: ByteSource<'_>,
        row: usize,
        work: &RowWork<'_>,
    ) -> Result<(), RowFailure> {
        let missing = || invalid("non-null byte source has no physical value");
        let position = source
            .mapped_row(row)
            .map_err(KernelFailure::from_domain)?
            .ok_or_else(missing)?;
        let len = source
            .value_len(row)
            .map_err(KernelFailure::from_domain)?
            .ok_or_else(missing)?;
        self.child(work, |mut value| {
            value.write(len, |writer, grow, observe| {
                writer.write_array_value(source.values().as_ref(), position, grow, observe)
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
        self.charge
            .finish(self.values, &mut work.checkpoints.borrow_mut())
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
    committed: &mut u64,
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
            *committed = check_append(
                writer.layout,
                writer.base,
                writer.written,
                writer.committed_rows,
            )?;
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
            const TEXT: bool = matches!(Domain::$domain, Domain::Text);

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
                        committed_rows: output.values.len(),
                        base: output.offset,
                        expected: run
                            .measured()
                            .or_else(|| (run.preflight() == TextPreflight::Row).then_some(0)),
                        measured: run.measured().is_some(),
                        written: 0,
                        row: output.values.begin_row(),
                        charge: &output.charge,
                        work,
                    });
                    let result = run.invoke(work, &mut writer);
                    let $writer(transaction) = writer;
                    if matches!(Domain::$domain, Domain::Json)
                        && matches!(result, Ok(RowResult::Value(())))
                        && transaction.written == 0
                    {
                        return Err(invalid("JSON output is missing its encoded frame"));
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
byte_output!(super::Json, JsonWriter, Json);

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
            check_append(layout, 0, limit as usize, 0).unwrap();
            let failure = check_append(layout, 0, limit as usize + 1, 0).unwrap_err();
            let facts = failure.failure_fact().representation().unwrap();
            assert_eq!(facts.boundary, RepresentationBoundary::MinimumUnit);
            assert_eq!(facts.required, Some(limit + 1));
            assert_eq!(facts.extent_limit, Some(limit));
            check_append(layout, limit - 1, 1, 1).unwrap();
            let result = check_append(layout, limit - 1, 2, 1);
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
        let work = RowWork {
            host: None,
            checkpoints: std::cell::RefCell::new(crate::EvaluationCheckpoints::new(&Control)),
        };
        let mut buffer = ByteBuffer::nested(ByteLayout::Utf8, &work).unwrap();
        buffer.offset = i32::MAX as u64 - 1;
        for (fail, measured) in [(true, false), (false, false), (false, true)] {
            let result = {
                let mut writer = TextWriter(ValueWriter {
                    layout: ByteLayout::Utf8,
                    committed_rows: 1,
                    base: buffer.offset,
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
            }
            assert_eq!(buffer.offset, i32::MAX as u64 - 1);
            assert!(buffer.values.is_empty());
        }
    }
}
